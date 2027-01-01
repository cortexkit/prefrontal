//! Durable schedule cadence for the wake plane.
//!
//! The manager invokes this pass on its existing maintenance cadence. Fresh
//! rows are armed from their durable creation/fire anchor, and due rows enter
//! the shared `wake_fire` queue before delivery policy
//! is resolved.

use std::collections::HashMap;

use chrono::{
    DateTime, Datelike, Days, Duration, Local, LocalResult, NaiveDate, NaiveDateTime, TimeZone,
    Timelike, Utc,
};
use prefrontal_core_store::agent_registry::{
    AgentRow, ResidenceHarness, ResidenceState, ResolveAgent, ResolveSessionAgent,
};
use prefrontal_core_store::residence_session_when_live;
use prefrontal_core_store::wake_delivery::{CreateWakeFireInput, WakeScheduleFireOutcome};
use prefrontal_core_store::wake_policy::{
    parse_named_zone, UrgencyAction, WakePayloadKind, WakeScheduleRow, WakeSourceKind, WakeWhenKind,
};
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::{json, Map, Value};

const MINUTE_MS: i64 = 60_000;
/// Floor for a recurring interval schedule. The interval is a bare millisecond
/// count, so a person's "every 60 seconds" written as `60` would otherwise
/// re-arm 60 ms later and file an inbox item on every pass until deleted.
/// Authoring refuses a shorter recurring interval; the driver clamps a stored
/// row to this floor so it can never fire faster than once a minute.
pub(crate) const RECURRING_INTERVAL_FLOOR_MS: i64 = 60_000;
/// Exact authoring refusal for a recurring interval below the floor.
pub const RECURRING_INTERVAL_FLOOR_TEXT: &str =
    "the interval is in milliseconds and must be at least 60000 (one minute)";
const MAX_CRON_SEARCH_MINUTES: usize = 8 * 366 * 24 * 60;
/// How far ahead, in wall-clock days, the calendar search looks for a matching
/// minute. It spans the eight-year window plus slack for a zone's offset
/// changing (by at most about a day) between the window's two ends.
const CRON_WALL_SEARCH_DAYS: u64 = 8 * 366 + 3;
/// Longest forward clock jump the search walks back across to find where it
/// began. The longest in the tz database skipped one whole day.
const MAX_CLOCK_GAP_MINUTES: usize = 2 * 24 * 60;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SchedulePassReport {
    pub armed: usize,
    pub fired: usize,
    pub invalid: usize,
    pub unroutable: usize,
    pub next_fire_at: Option<i64>,
}

impl SchedulePassReport {
    fn note_next_fire_at(&mut self, at: i64) {
        self.next_fire_at = Some(self.next_fire_at.map_or(at, |current| current.min(at)));
    }
}

/// Keep retry deadlines separate from the schedule's stored `next_fire_at`
/// so a blocked occurrence keeps its original due time and identity.
#[derive(Default)]
pub struct ScheduleRetries(HashMap<String, ScheduleRetry>);
prefrontal_core::held_bytes!(entries(0) ScheduleRetries { 0 });

struct ScheduleRetry {
    due_at: i64,
    retry_at: i64,
}
prefrontal_core::held_bytes!(none: ScheduleRetry);

impl ScheduleRetries {
    fn defer(
        &mut self,
        report: &mut SchedulePassReport,
        schedule_id: String,
        due_at: i64,
        retry_at: i64,
    ) {
        self.0
            .insert(schedule_id, ScheduleRetry { due_at, retry_at });
        report.note_next_fire_at(retry_at);
    }
}

#[derive(Debug, Clone)]
struct ScheduleRoute {
    agent: AgentRow,
    session_id: String,
}

#[derive(Debug, Clone)]
struct CronField {
    allowed: Vec<bool>,
    wildcard: bool,
    min: u32,
}

impl CronField {
    fn contains(&self, value: u32) -> bool {
        value
            .checked_sub(self.min)
            .and_then(|index| self.allowed.get(index as usize))
            .copied()
            .unwrap_or(false)
    }
}

#[derive(Debug, Clone)]
struct CronSchedule {
    minute: CronField,
    hour: CronField,
    day_of_month: CronField,
    month: CronField,
    day_of_week: CronField,
}

impl CronSchedule {
    fn parse(expression: &str) -> Result<Self, String> {
        let fields = expression.split_whitespace().collect::<Vec<_>>();
        if fields.len() != 5 {
            return Err("cron expression must contain exactly five fields".to_owned());
        }
        Ok(Self {
            minute: parse_cron_field(fields[0], 0, 59, false)?,
            hour: parse_cron_field(fields[1], 0, 23, false)?,
            day_of_month: parse_cron_field(fields[2], 1, 31, false)?,
            month: parse_cron_field(fields[3], 1, 12, false)?,
            day_of_week: parse_cron_field(fields[4], 0, 7, true)?,
        })
    }

    fn matches<T: TimeZone>(&self, candidate: DateTime<T>) -> bool {
        if !self.minute.contains(candidate.minute())
            || !self.hour.contains(candidate.hour())
            || !self.month.contains(candidate.month())
        {
            return false;
        }
        self.day_matches(&candidate)
    }

    fn day_matches<D: Datelike>(&self, date: &D) -> bool {
        let day_of_month = self.day_of_month.contains(date.day());
        let day_of_week = self
            .day_of_week
            .contains(date.weekday().num_days_from_sunday());
        // Vixie cron's day rule: when either day field starts with `*` (a bare
        // wildcard or a `*/n` step) both fields must match; only when both are
        // restricted lists does either one suffice. Treating `*/1` as restricted
        // turned a Monday-only schedule into a daily one.
        if self.day_of_month.wildcard || self.day_of_week.wildcard {
            day_of_month && day_of_week
        } else {
            day_of_month || day_of_week
        }
    }

    fn next_after(&self, anchor_ms: i64, tz: Option<&str>) -> Result<i64, String> {
        self.next_after_counting(anchor_ms, tz, &mut 0)
    }

    /// Finds the first whole UTC minute after `anchor_ms` whose wall clock
    /// matches. It returns the same instant as checking every minute of the
    /// eight-year window in turn, but after each miss it jumps straight to the
    /// next instant whose wall clock could match. `steps` counts the loop
    /// iterations so tests can show the search stays short.
    fn next_after_counting(
        &self,
        anchor_ms: i64,
        tz: Option<&str>,
        steps: &mut usize,
    ) -> Result<i64, String> {
        let zone = tz
            .map(|raw| parse_named_zone(raw).map_err(|_| format!("unknown schedule tz {raw:?}")))
            .transpose()?;
        let first_minute = anchor_ms
            .checked_div(MINUTE_MS)
            .and_then(|minute| minute.checked_add(1))
            .and_then(|minute| minute.checked_mul(MINUTE_MS))
            .ok_or_else(|| "cron anchor is outside the supported timestamp range".to_owned())?;
        // The minute-by-minute search this replaces examined exactly
        // MAX_CRON_SEARCH_MINUTES candidates; a first match at or past this
        // end is reported as no occurrence, just as it was then.
        let search_end = first_minute.saturating_add(MAX_CRON_SEARCH_MINUTES as i64 * MINUTE_MS);
        let mut candidate_ms = first_minute;
        while candidate_ms < search_end {
            *steps += 1;
            let candidate =
                DateTime::<Utc>::from_timestamp_millis(candidate_ms).ok_or_else(|| {
                    "cron candidate is outside the supported timestamp range".to_owned()
                })?;
            // Cursors are absolute instants; matching uses the schedule's wall clock.
            let matches = if let Some(zone) = zone {
                self.matches_in_zone(candidate, &zone)
            } else {
                self.matches_in_zone(candidate, &Local)
            };
            if matches {
                return Ok(candidate_ms);
            }
            let next = if let Some(zone) = zone {
                self.next_possible_instant(candidate, &zone, steps)
            } else {
                self.next_possible_instant(candidate, &Local, steps)
            };
            let Some(next) = next else {
                break;
            };
            candidate_ms = next;
        }
        Err("cron expression has no occurrence in the next eight years".to_owned())
    }

    /// The next whole UTC minute after `candidate` (which did not match) that
    /// could match, or `None` when no wall-clock minute matches before the
    /// search window ends.
    ///
    /// Every skipped instant either shows a wall-clock minute the calendar
    /// fields rule out, or repeats a wall-clock minute during a backward clock
    /// change, which `matches_in_zone` never matches. When the exact landing
    /// instant is unclear, the result falls back to the next minute, which is
    /// always safe. This relies on clock changes in one zone being more than a
    /// couple of hours apart, which holds for every zone in the tz database.
    fn next_possible_instant<T: TimeZone>(
        &self,
        candidate: DateTime<Utc>,
        zone: &T,
        steps: &mut usize,
    ) -> Option<i64> {
        let candidate_ms = candidate.timestamp_millis();
        let one_minute_later = candidate_ms.saturating_add(MINUTE_MS);
        let wall = candidate.with_timezone(zone).naive_local();
        let last_day = wall
            .date()
            .checked_add_days(Days::new(CRON_WALL_SEARCH_DAYS))
            .unwrap_or(NaiveDate::MAX);
        let next_wall = self.next_wall_minute_after(wall, last_day, steps)?;
        // The earliest instant whose wall clock reaches `next_wall`.
        let earliest = match zone.from_local_datetime(&next_wall) {
            LocalResult::Single(at) => Some(at.timestamp_millis()),
            // A backward change shows `next_wall` twice. Only the first can
            // match; the second is a lower bound when the first has passed.
            LocalResult::Ambiguous(first, second) => [first, second]
                .into_iter()
                .map(|at| at.timestamp_millis())
                .find(|at| *at > candidate_ms),
            // A forward change skipped `next_wall`; `matches_in_zone` matches
            // the skipped minutes at the first instant after the jump.
            LocalResult::None => first_instant_after_gap(zone, next_wall, steps),
        };
        // Candidates are whole UTC minutes, so round up onto that grid.
        Some(
            earliest
                .and_then(ceil_to_minute)
                .filter(|at| *at > candidate_ms)
                .unwrap_or(one_minute_later),
        )
    }

    /// The first wall-clock minute strictly after `after` whose month, day,
    /// hour and minute fields all match, or `None` if none does through
    /// `last_day`. Disallowed months are skipped whole, then disallowed days,
    /// and only the hours and minutes of an allowed day are scanned.
    fn next_wall_minute_after(
        &self,
        after: NaiveDateTime,
        last_day: NaiveDate,
        steps: &mut usize,
    ) -> Option<NaiveDateTime> {
        let start = after
            .date()
            .and_hms_opt(after.hour(), after.minute(), 0)?
            .checked_add_signed(Duration::minutes(1))?;
        let mut date = start.date();
        let mut from_hour = start.hour();
        let mut from_minute = start.minute();
        while date <= last_day {
            *steps += 1;
            if !self.month.contains(date.month()) {
                date = if date.month() == 12 {
                    NaiveDate::from_ymd_opt(date.year().checked_add(1)?, 1, 1)?
                } else {
                    NaiveDate::from_ymd_opt(date.year(), date.month() + 1, 1)?
                };
                (from_hour, from_minute) = (0, 0);
                continue;
            }
            if self.day_matches(&date) {
                if let Some((hour, minute)) = self.first_time_from(from_hour, from_minute) {
                    return date.and_hms_opt(hour, minute, 0);
                }
            }
            date = date.succ_opt()?;
            (from_hour, from_minute) = (0, 0);
        }
        None
    }

    /// The first allowed hour and minute at or after `from_hour:from_minute`
    /// on the same day.
    fn first_time_from(&self, from_hour: u32, from_minute: u32) -> Option<(u32, u32)> {
        (from_hour..24)
            .filter(|hour| self.hour.contains(*hour))
            .find_map(|hour| {
                let first_minute = if hour == from_hour { from_minute } else { 0 };
                (first_minute..60)
                    .find(|minute| self.minute.contains(*minute))
                    .map(|minute| (hour, minute))
            })
    }

    fn matches_in_zone<T: TimeZone>(&self, candidate: DateTime<Utc>, zone: &T) -> bool {
        let wall = candidate.with_timezone(zone);
        let repeated = matches!(zone.from_local_datetime(&wall.naive_local()), chrono::LocalResult::Ambiguous(first, _) if first.timestamp_millis() != candidate.timestamp_millis());
        if self.matches(wall.clone()) && !repeated {
            return true;
        }
        // A forward jump erases wall minutes. Match the missing minutes at
        // the first valid instant, without inventing an invalid timestamp.
        let previous = (candidate - Duration::minutes(1)).with_timezone(zone);
        let missing = (wall.naive_local() - previous.naive_local()).num_minutes() - 1;
        missing > 0
            && (1..=missing).any(|minute| {
                self.matches((previous.naive_local() + Duration::minutes(minute)).and_utc())
            })
    }
}

/// `wall` falls inside a forward clock jump. Returns a time just after the last
/// wall-clock minute before the jump, which rounds up to the first whole minute
/// after the jump. `None` when no valid minute lies within the walk-back limit.
fn first_instant_after_gap<T: TimeZone>(
    zone: &T,
    wall: NaiveDateTime,
    steps: &mut usize,
) -> Option<i64> {
    let mut probe = wall;
    for _ in 0..MAX_CLOCK_GAP_MINUTES {
        *steps += 1;
        probe = probe.checked_sub_signed(Duration::minutes(1))?;
        if let Some(before) = zone.from_local_datetime(&probe).latest() {
            return before.timestamp_millis().checked_add(1);
        }
    }
    None
}

/// Rounds a timestamp up to a whole UTC minute.
fn ceil_to_minute(ms: i64) -> Option<i64> {
    match ms.rem_euclid(MINUTE_MS) {
        0 => Some(ms),
        remainder => ms.checked_add(MINUTE_MS - remainder),
    }
}

fn parse_cron_field(
    raw: &str,
    min: u32,
    source_max: u32,
    sunday_seven: bool,
) -> Result<CronField, String> {
    let output_max = if sunday_seven { 6 } else { source_max };
    let mut allowed = vec![false; (output_max - min + 1) as usize];
    if raw.is_empty() {
        return Err("cron fields cannot be empty".to_owned());
    }
    for item in raw.split(',') {
        if item.is_empty() {
            return Err(format!("invalid empty cron list item in '{raw}'"));
        }
        let has_step = item.contains('/');
        let (base, step) = match item.split_once('/') {
            Some((base, step)) if !base.is_empty() && !step.is_empty() => {
                let step = step
                    .parse::<u32>()
                    .map_err(|_| format!("invalid cron step '{step}'"))?;
                if step == 0 {
                    return Err("cron step must be positive".to_owned());
                }
                (base, step)
            }
            Some(_) => return Err(format!("invalid cron step expression '{item}'")),
            None => (item, 1),
        };
        let (start, end) = if base == "*" {
            (min, source_max)
        } else if let Some((start, end)) = base.split_once('-') {
            (
                parse_cron_number(start, min, source_max)?,
                parse_cron_number(end, min, source_max)?,
            )
        } else {
            let value = parse_cron_number(base, min, source_max)?;
            (value, if has_step { source_max } else { value })
        };
        if start > end {
            return Err(format!("cron range starts after it ends in '{item}'"));
        }
        for value in (start..=end).step_by(step as usize) {
            let normalized = if sunday_seven && value == 7 { 0 } else { value };
            allowed[(normalized - min) as usize] = true;
        }
    }
    Ok(CronField {
        allowed,
        wildcard: raw.starts_with('*'),
        min,
    })
}

fn parse_cron_number(raw: &str, min: u32, max: u32) -> Result<u32, String> {
    let value = raw
        .parse::<u32>()
        .map_err(|_| format!("invalid cron number '{raw}'"))?;
    if !(min..=max).contains(&value) {
        return Err(format!("cron number '{value}' is outside {min}..={max}"));
    }
    Ok(value)
}

fn interval_ms(row: &WakeScheduleRow) -> Result<i64, String> {
    parse_interval_ms(&row.when_expr)
}

fn parse_interval_ms(when_expr: &str) -> Result<i64, String> {
    let parsed = when_expr
        .parse::<u64>()
        .map_err(|_| "interval must be a positive millisecond integer".to_owned())?;
    i64::try_from(parsed)
        .ok()
        .filter(|value| *value > 0)
        .ok_or_else(|| "interval is outside the supported timestamp range".to_owned())
}

fn instant_ms(row: &WakeScheduleRow) -> Result<i64, String> {
    parse_instant_ms(&row.when_expr)
}

fn parse_instant_ms(when_expr: &str) -> Result<i64, String> {
    let timestamp = DateTime::parse_from_rfc3339(when_expr)
        .map_err(|error| format!("invalid ISO-8601 instant: {error}"))?
        .timestamp_millis();
    (timestamp >= 0)
        .then_some(timestamp)
        .ok_or_else(|| "instant must be a non-negative timestamp".to_owned())
}

/// Whether a cron expression can ever fire from `anchor_ms`. Authoring calls this
/// so an expression the parser accepts but the calendar never matches (`0 0 31 2 *`)
/// is refused at the door instead of being stored: an accepted row with no
/// occurrence made every recovery pass repeat the full eight-year search (then
/// about 4.2 million minute checks, 175 ms) before any wake could be delivered,
/// and the pass never remembered the failure.
pub fn cron_first_occurrence(
    expression: &str,
    tz: Option<&str>,
    anchor_ms: i64,
) -> Result<i64, String> {
    CronSchedule::parse(expression)?.next_after(anchor_ms, tz)
}

pub fn timed_schedule_problem(
    kind: WakeWhenKind,
    expr: &str,
    anchor: i64,
    one_shot: bool,
) -> Option<String> {
    match kind {
        WakeWhenKind::Cron => None,
        WakeWhenKind::Interval => match parse_interval_ms(expr) {
            Ok(interval) => {
                // A recurring interval below the floor could fire, just too
                // often, so it gets its own refusal text without the
                // "can never fire" prefix the authoring caller adds to the
                // other shapes. A one-shot "in 30 seconds" stays valid.
                if !one_shot && interval < RECURRING_INTERVAL_FLOOR_MS {
                    return Some(RECURRING_INTERVAL_FLOOR_TEXT.to_owned());
                }
                anchor.checked_add(interval).is_none().then(|| {
                    "interval occurrence overflowed the supported timestamp range".to_owned()
                })
            }
            Err(error) => Some(error),
        },
        WakeWhenKind::Instant => parse_instant_ms(expr).err(),
    }
}

/// Effective interval for arming a stored row. A recurring interval below the
/// floor re-arms at the floor, never faster than once a minute; one-shot
/// intervals keep their authored delay.
fn effective_interval_ms(row: &WakeScheduleRow) -> Result<i64, String> {
    let interval = interval_ms(row)?;
    if row.one_shot || row.when_kind != WakeWhenKind::Interval {
        Ok(interval)
    } else {
        Ok(interval.max(RECURRING_INTERVAL_FLOOR_MS))
    }
}

fn schedule_prompt(payload: &Map<String, Value>) -> Result<&str, String> {
    payload
        .get("prompt")
        .and_then(Value::as_str)
        .filter(|prompt| !prompt.trim().is_empty())
        .ok_or_else(|| "schedule payload has no non-empty prompt".to_owned())
}

pub fn schedule_payload_problem(payload: &Map<String, Value>) -> Option<String> {
    schedule_prompt(payload).err()
}

fn initial_fire_at(row: &WakeScheduleRow) -> Result<i64, String> {
    let anchor = row.last_fired_at.unwrap_or(row.created_at);
    match row.when_kind {
        WakeWhenKind::Cron => {
            CronSchedule::parse(&row.when_expr)?.next_after(anchor, row.tz.as_deref())
        }
        WakeWhenKind::Interval => {
            anchor
                .checked_add(effective_interval_ms(row)?)
                .ok_or_else(|| {
                    "interval occurrence overflowed the supported timestamp range".to_owned()
                })
        }
        WakeWhenKind::Instant => instant_ms(row),
    }
}

fn next_fire_after_catch_up(row: &WakeScheduleRow, now_ms: i64) -> Result<Option<i64>, String> {
    if row.one_shot {
        return Ok(None);
    }
    match row.when_kind {
        WakeWhenKind::Cron => CronSchedule::parse(&row.when_expr)?
            .next_after(now_ms, row.tz.as_deref())
            .map(Some),
        WakeWhenKind::Interval => now_ms
            .checked_add(effective_interval_ms(row)?)
            .map(Some)
            .ok_or_else(|| {
                "interval occurrence overflowed the supported timestamp range".to_owned()
            }),
        // An instant has no second occurrence even if a direct store caller did
        // not mark it one-shot.
        WakeWhenKind::Instant => Ok(None),
    }
}

fn residence_session(agent: AgentRow) -> Result<ScheduleRoute, String> {
    if agent.terminal.is_some() {
        return Err("target agent is not live".to_owned());
    }
    let residence = agent
        .residence
        .as_ref()
        .ok_or_else(|| "target agent has no residence".to_owned())?;
    // Plugin heads and runner-written heads can receive wakes through their
    // native session. Legacy Broca residences remain unroutable because
    // the Live-required extractor below finds no session in them.
    if !(matches!(
        residence.harness,
        ResidenceHarness::OpenCode | ResidenceHarness::Pi
    ) || crate::residence::is_runner_written_head_harness(residence.harness))
        || residence.state != ResidenceState::Live
    {
        return Err(format!(
            "target agent has no live interactive residence ({:?}, {:?})",
            residence.harness, residence.state
        ));
    }
    // The session is read through the shared Live-required extractor, so a
    // blank session reads as no session rather than as a routable address.
    let session_id = residence_session_when_live(residence)
        .ok_or_else(|| "target residence has no session".to_owned())?;
    Ok(ScheduleRoute { agent, session_id })
}

// `None` means the reader saw a terminal target, which the writer must confirm.
fn resolve_route(
    store: &AlfonsoCoreStore,
    row: &WakeScheduleRow,
) -> Result<Option<ScheduleRoute>, String> {
    let agent_id = if let Some(agent_id) = row.target_agent_id() {
        agent_id.to_owned()
    } else {
        // Rows written before authors were stamped as agents carry the
        // session of the primary that created them; it resolves only while
        // that session is still the agent's residence.
        let session_id = row
            .created_by
            .strip_prefix("user:")
            .filter(|session| !session.is_empty())
            .ok_or_else(|| "non-agent schedule has no primary-session author".to_owned())?;
        match store
            .resolve_live_agent_id_by_session_id(session_id)
            .map_err(|error| error.to_string())?
        {
            ResolveSessionAgent::Live(agent_id) => agent_id,
            ResolveSessionAgent::Ambiguous => {
                return Err("primary-session author resolves ambiguously".to_owned())
            }
            ResolveSessionAgent::NotFound => {
                return Err("primary-session author has no live registry residence".to_owned())
            }
        }
    };
    match store
        .resolve_agent(&agent_id)
        .map_err(|error| error.to_string())?
    {
        ResolveAgent::Live(agent) => residence_session(agent).map(Some),
        ResolveAgent::Gone(_) => Ok(None),
        ResolveAgent::NotFound => Err("target agent does not exist".to_owned()),
    }
}

fn scheduled_content(
    row: &WakeScheduleRow,
    due_at_ms: i64,
    now_ms: i64,
) -> Result<(String, Value), String> {
    // The payload is a prompt, and the caller logs this error.
    let mut payload =
        serde_json::from_str::<Map<String, Value>>(&row.payload_json).map_err(|error| {
            format!(
                "schedule payload is not an object: {}",
                prefrontal_core::json_error_place(&error)
            )
        })?;
    let prompt = schedule_prompt(&payload)?.to_owned();
    payload.remove("prompt");
    let user_prose = match row.payload_kind {
        WakePayloadKind::WakePrompt => prompt,
        WakePayloadKind::MintWork => {
            let title = payload
                .remove("title")
                .and_then(|value| value.as_str().map(str::to_owned))
                .filter(|value| !value.trim().is_empty())
                .unwrap_or_else(|| "Untitled work".to_owned());
            format!("Scheduled work \"{title}\" is ready to mint. {prompt}")
        }
    };
    let value = if payload.is_empty() {
        Value::Null
    } else {
        Value::Object(payload)
    };
    let machine_value = if due_at_ms < now_ms {
        json!({
            "late_due_at_ms": due_at_ms,
            "delay_ms": now_ms.saturating_sub(due_at_ms),
            "value": value,
        })
    } else {
        value
    };
    Ok((user_prose, machine_value))
}

fn schedule_fire_input_key(
    schedule_id: &str,
    due_at_ms: i64,
    user_prose: &str,
    machine_value: &Value,
) -> Result<String, String> {
    let content = json!({
        "user_prose": user_prose,
        "machine_value": machine_value,
    });
    let canonical = prefrontal_core::rfc8785::canonical_json(&content)
        .map_err(|error| format!("canonicalize schedule fire content: {error}"))?;
    let edition = blake3::hash(canonical.as_bytes()).to_hex();
    Ok(format!("{schedule_id}:{due_at_ms}:c{}", &edition[..16]))
}

/// Arm fresh rows and mint each currently-due occurrence at most once. Cron and
/// interval catch-up always re-arm from `now_ms`, so downtime creates one honest
/// fire rather than a burst of historical occurrences.
pub fn run_schedule_pass<F>(
    store: &AlfonsoCoreStore,
    now_ms: i64,
    retry_interval_ms: i64,
    retries: &mut ScheduleRetries,
    mut directory_for_session: F,
) -> Result<SchedulePassReport, String>
where
    F: FnMut(&str) -> Option<String>,
{
    if now_ms < 0 {
        return Err("schedule pass timestamp must be non-negative".to_owned());
    }
    let (rows, next_fire_at) = store
        .wake_schedule_pass_inputs(now_ms)
        .map_err(|error| error.to_string())?;
    let mut report = SchedulePassReport {
        next_fire_at,
        ..SchedulePassReport::default()
    };
    // Keep only retries for occurrences still due in this snapshot. Deleted,
    // retired and advanced schedules no longer need a remembered deadline.
    let previous_retries = std::mem::take(retries);
    let retry_at = now_ms.saturating_add(retry_interval_ms);
    for mut row in rows {
        if let Err(error) = scheduled_content(&row, now_ms, now_ms) {
            if store
                .fail_wake_schedule(&row, now_ms)
                .map_err(|error| error.to_string())?
            {
                report.invalid += 1;
                eprintln!(
                    "[wake] schedule {} has invalid payload: {error}",
                    row.schedule_id
                );
            }
            continue;
        }
        let due_at_ms = match (row.next_fire_at, row.last_fired_at) {
            (Some(due_at_ms), _) => due_at_ms,
            (None, Some(_)) => continue,
            (None, None) => match initial_fire_at(&row) {
                Ok(due_at_ms) => due_at_ms,
                Err(error) => {
                    if store
                        .fail_wake_schedule(&row, now_ms)
                        .map_err(|error| error.to_string())?
                    {
                        report.invalid += 1;
                        eprintln!(
                            "[wake] schedule {} cannot be armed: {error}",
                            row.schedule_id
                        );
                    }
                    continue;
                }
            },
        };
        if let Some(retry) = previous_retries.0.get(&row.schedule_id) {
            if retry.due_at == due_at_ms && retry.retry_at > now_ms {
                retries.defer(&mut report, row.schedule_id, due_at_ms, retry.retry_at);
                continue;
            }
        }
        if row.next_fire_at.is_none() {
            match store.arm_wake_schedule(&row.schedule_id, due_at_ms, now_ms) {
                Ok(true) => {
                    report.armed += 1;
                    row.next_fire_at = Some(due_at_ms);
                }
                Ok(false) => continue,
                Err(error) => {
                    report.invalid += 1;
                    eprintln!("[wake] schedule {} arm failed: {error}", row.schedule_id);
                    retries.defer(&mut report, row.schedule_id, due_at_ms, retry_at);
                    continue;
                }
            }
        }
        if due_at_ms > now_ms {
            report.note_next_fire_at(due_at_ms);
            continue;
        }
        let route = match resolve_route(store, &row) {
            Ok(Some(route)) => route,
            Ok(None) => {
                if !store
                    .fail_wake_schedule_for_gone_target(&row, now_ms)
                    .map_err(|error| error.to_string())?
                {
                    report.unroutable += 1;
                    retries.defer(&mut report, row.schedule_id, due_at_ms, retry_at);
                }
                continue;
            }
            Err(error) => {
                report.unroutable += 1;
                eprintln!(
                    "[wake] due schedule {} has no delivery target: {error}",
                    row.schedule_id
                );
                retries.defer(&mut report, row.schedule_id, due_at_ms, retry_at);
                continue;
            }
        };
        let next_fire_at_ms = match next_fire_after_catch_up(&row, now_ms) {
            Ok(next_fire_at_ms) => next_fire_at_ms,
            Err(error) => {
                if store
                    .fail_wake_schedule(&row, now_ms)
                    .map_err(|error| error.to_string())?
                {
                    report.invalid += 1;
                    eprintln!(
                        "[wake] due schedule {} cannot be re-armed: {error}",
                        row.schedule_id
                    );
                }
                continue;
            }
        };
        let (user_prose, machine_value) = match scheduled_content(&row, due_at_ms, now_ms) {
            Ok(content) => content,
            Err(error) => {
                report.invalid += 1;
                eprintln!(
                    "[wake] due schedule {} has invalid payload: {error}",
                    row.schedule_id
                );
                retries.defer(&mut report, row.schedule_id, due_at_ms, retry_at);
                continue;
            }
        };
        let input_key =
            match schedule_fire_input_key(&row.schedule_id, due_at_ms, &user_prose, &machine_value)
            {
                Ok(key) => key,
                Err(error) => {
                    report.invalid += 1;
                    eprintln!(
                        "[wake] due schedule {} has invalid content: {error}",
                        row.schedule_id
                    );
                    retries.defer(&mut report, row.schedule_id, due_at_ms, retry_at);
                    continue;
                }
            };
        let input = CreateWakeFireInput {
            episode_key: None,
            origin_flow_id: None,
            origin_flow_version: None,
            claimed_kind: None,
            requested_action: None,
            action_cap: None,
            agent_id: route.agent.agent_id,
            source_kind: WakeSourceKind::Schedule,
            source_key: row.schedule_id.clone(),
            input_key,
            user_prose,
            machine_value,
            delivery_directory: directory_for_session(&route.session_id),
            // The delivery pass always resolves the live policy immediately
            // before composition.
            delivery_action: UrgencyAction::Piggyback,
            due_at: due_at_ms,
            created_at: now_ms,
        };
        match store.enqueue_due_wake_schedule_fire(
            &row.schedule_id,
            due_at_ms,
            now_ms,
            next_fire_at_ms,
            &input,
        ) {
            Ok(WakeScheduleFireOutcome::Fired(_)) => {
                report.fired += 1;
                if let Some(next_fire_at_ms) = next_fire_at_ms {
                    report.note_next_fire_at(next_fire_at_ms);
                }
            }
            Ok(WakeScheduleFireOutcome::NotDue) => {}
            Err(error) => {
                report.invalid += 1;
                eprintln!(
                    "[wake] due schedule {} fire transaction failed: {error}",
                    row.schedule_id
                );
                retries.defer(&mut report, row.schedule_id, due_at_ms, retry_at);
            }
        }
    }
    Ok(report)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use chrono::TimeZone;
    use prefrontal_core_store::agent_registry::{AgentResidence, AgentRole, CreateAgentRow};
    use prefrontal_core_store::inbox::InboxItem;
    use prefrontal_core_store::wake_policy::{
        CreateWakeScheduleInput, WakeScheduleCreator, WakeScopeKind,
    };
    use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests};

    use super::*;

    const BACKSTOP_MS: i64 = crate::module_config::PARKED_OWNER_BACKSTOP_MS;

    fn run_schedule_pass(
        store: &AlfonsoCoreStore,
        now: i64,
        directory_for_session: impl FnMut(&str) -> Option<String>,
    ) -> Result<SchedulePassReport, String> {
        super::run_schedule_pass(
            store,
            now,
            BACKSTOP_MS,
            &mut ScheduleRetries::default(),
            directory_for_session,
        )
    }

    static NEXT_DATABASE: AtomicU64 = AtomicU64::new(1);

    /// Drives a project-scoped interval schedule through a residence rotation
    /// of its still-live head. `author` is the created_by stamp under test.
    fn schedule_across_head_rotation(author: &str, rotate: bool) -> (usize, Option<i64>) {
        use prefrontal_core_store::agent_registry::{NewResidenceFlip, ResolveSessionAgent};
        let store = fresh_store();
        let head = create_agent(&store, "RotationHead", "old-head-session", AgentRole::Head);
        let created = timestamp(24, 8, 0);
        let due = created + 60_000;
        let author = author.replace("{agent}", &head.agent_id);
        // The creator kind stays User: a primary authored it, and the author
        // stamp records which agent that primary was.
        let mut input = schedule_input(
            WakeScopeKind::Project,
            head.project_id.as_deref().unwrap(),
            WakeWhenKind::Interval,
            "60000",
            false,
            "user:old-head-session",
            created,
        );
        input.created_by = author;
        let schedule = store.create_wake_schedule(&input).unwrap();
        assert_eq!(
            run_schedule_pass(&store, created, |_| Some("/project".into()))
                .unwrap()
                .armed,
            1
        );
        if rotate {
            let old = head.residence.as_ref().unwrap();
            let destination = AgentResidence {
                address_json: r#"{"server":"server","session":"new-head-session","version":1}"#
                    .into(),
                epoch: old.epoch + 1,
                ..old.clone()
            };
            store
                .begin_residence_flip(&NewResidenceFlip {
                    agent_id: head.agent_id.clone(),
                    flip_id: "rotation-proof".into(),
                    canonical_input_hash: "a".repeat(64),
                    expected_residence_epoch: old.epoch,
                    expected_machine_id: Some(old.machine_id.clone()),
                    expected_harness: Some(old.harness),
                    destination,
                    mode: "graceful".into(),
                    started_at_ms: created + 1,
                })
                .unwrap();
            store
                .advance_residence_flip(
                    &head.agent_id,
                    "rotation-proof",
                    "prepared",
                    "source_revoked",
                    created + 2,
                )
                .unwrap();
            store
                .mint_flip_destination(&head.agent_id, "rotation-proof", created + 3)
                .unwrap();
            store
                .advance_residence_flip(
                    &head.agent_id,
                    "rotation-proof",
                    "destination_minted",
                    "destination_materialized",
                    created + 4,
                )
                .unwrap();
            store
                .complete_residence_flip(&head.agent_id, "rotation-proof", "{}", created + 5)
                .unwrap();
            assert!(matches!(
                store
                    .resolve_live_agent_id_by_session_id("old-head-session")
                    .unwrap(),
                ResolveSessionAgent::NotFound
            ));
        }
        run_schedule_pass(&store, due, |_| Some("/project".into())).unwrap();
        run_schedule_pass(&store, due + 60_000, |_| Some("/project".into())).unwrap();
        let fires = schedule_items(&store, &head.agent_id).len();
        let row = store
            .get_wake_schedule(&schedule.schedule_id)
            .unwrap()
            .unwrap();
        (fires, row.next_fire_at)
    }

    /// A project schedule authored as its agent follows that agent to its new
    /// residence. Authored as a session it went permanently unroutable after
    /// the head rotated, with every due pass reporting unroutable.
    #[test]
    fn a_project_schedule_authored_as_its_agent_survives_head_rotation() {
        let created = timestamp(24, 8, 0);
        let due = created + 60_000;
        assert_eq!(
            schedule_across_head_rotation("agent:{agent}", true),
            (2, Some(due + 120_000))
        );
        assert_eq!(
            schedule_across_head_rotation("user:old-head-session", false),
            (2, Some(due + 120_000)),
            "the session form still routes while the session is the residence"
        );
        assert_eq!(
            schedule_across_head_rotation("user:old-head-session", true).0,
            0,
            "a pre-stamp row authored as a session is the documented legacy gap"
        );
    }

    fn local(y: i32, m: u32, d: u32, h: u32, mi: u32) -> DateTime<Local> {
        Local.with_ymd_and_hms(y, m, d, h, mi, 0).single().unwrap()
    }

    // 2026-08-01 is a Saturday and 2026-08-03 is a Monday. A stepped day-of-month
    // (`*/1`) counts as a wildcard under Vixie's day rule, so the Monday field must
    // still govern; the pre-fix evaluator fired every day.
    #[test]
    fn stepped_day_of_month_wildcard_keeps_the_day_of_week_constraint() {
        let monday_only = CronSchedule::parse("0 9 */1 * 1").unwrap();
        assert!(
            !monday_only.matches(local(2026, 8, 1, 9, 0)),
            "Saturday must not fire"
        );
        assert!(monday_only.matches(local(2026, 8, 3, 9, 0)), "Monday fires");

        let every_other_day_on_monday = CronSchedule::parse("0 9 */2 * 1").unwrap();
        assert!(
            every_other_day_on_monday.matches(local(2026, 8, 3, 9, 0)),
            "3rd is odd and Monday"
        );
        assert!(
            !every_other_day_on_monday.matches(local(2026, 8, 10, 9, 0)),
            "10th is even: excluded by the step"
        );
        assert!(
            !every_other_day_on_monday.matches(local(2026, 8, 5, 9, 0)),
            "Wednesday: excluded by the weekday"
        );

        let both_restricted = CronSchedule::parse("0 9 15 * 1").unwrap();
        assert!(
            both_restricted.matches(local(2026, 8, 15, 9, 0)),
            "the 15th (Saturday) fires under the OR rule"
        );
        assert!(
            both_restricted.matches(local(2026, 8, 3, 9, 0)),
            "Monday fires under the OR rule"
        );
        assert!(!both_restricted.matches(local(2026, 8, 4, 9, 0)));
    }

    /// Pending schedule inbox items for `agent`, oldest first. The schedule
    /// driver files inbox items instead of wake fires; these assertions read
    /// the items the legacy fire assertions used to read.
    #[allow(dead_code)]
    fn schedule_items(store: &AlfonsoCoreStore, agent: &str) -> Vec<InboxItem> {
        use prefrontal_core_store::inbox::InboxTarget;
        store
            .inbox_pending_items(&InboxTarget::Head(agent.into()))
            .unwrap()
            .into_iter()
            .filter(|item| item.family == "schedule")
            .collect()
    }

    fn fresh_store() -> AlfonsoCoreStore {
        let id = NEXT_DATABASE.fetch_add(1, Ordering::Relaxed);
        let scratch = prefrontal_test_support::ScratchDir::new("prefrontal-schedule-driver");
        let root = scratch.path();
        open_migrated_for_tests(&dev_descriptor(
            &format!("schedule-driver-{id}"),
            root.join("core.sqlite").to_string_lossy(),
        ))
        .unwrap()
        .with_test_scratch(scratch)
    }

    fn fresh_store_with_path() -> (AlfonsoCoreStore, std::path::PathBuf) {
        let id = NEXT_DATABASE.fetch_add(1, Ordering::Relaxed);
        let scratch = prefrontal_test_support::ScratchDir::new("prefrontal-schedule-driver");
        let path = scratch.path().join("core.sqlite");
        let store = open_migrated_for_tests(&dev_descriptor(
            &format!("schedule-driver-{id}"),
            path.to_string_lossy(),
        ))
        .unwrap()
        .with_test_scratch(scratch);
        (store, path)
    }

    fn timestamp(day: u32, hour: u32, minute: u32) -> i64 {
        Utc.with_ymd_and_hms(2026, 8, day, hour, minute, 0)
            .single()
            .unwrap()
            .timestamp_millis()
    }

    fn local_timestamp(day: u32, hour: u32, minute: u32) -> i64 {
        Local
            .with_ymd_and_hms(2026, 8, day, hour, minute, 0)
            .single()
            .unwrap()
            .timestamp_millis()
    }

    fn create_agent(
        store: &AlfonsoCoreStore,
        name: &str,
        session: &str,
        role: AgentRole,
    ) -> AgentRow {
        create_agent_on(store, name, session, role, ResidenceHarness::OpenCode)
    }

    fn create_agent_on(
        store: &AlfonsoCoreStore,
        name: &str,
        session: &str,
        role: AgentRole,
        harness: ResidenceHarness,
    ) -> AgentRow {
        let local_machine = store.ensure_local_machine_binding().unwrap();
        let project_id =
            matches!(role, AgentRole::Head | AgentRole::Hiree).then(|| format!("project-{name}"));
        store
            .create_agent_row(&CreateAgentRow {
                name: name.to_owned(),
                tag: name.to_ascii_lowercase(),
                role,
                project_id,
                workspace_id: None,
                persona_ref: None,
                residence: AgentResidence {
                    machine_id: local_machine.machine_id,
                    harness,
                    address_json: match harness {
                        ResidenceHarness::OpenCode2
                        | ResidenceHarness::ClaudeCode
                        | ResidenceHarness::Antigravity => {
                            format!(r#"{{"session":"{session}"}}"#)
                        }
                        ResidenceHarness::OpenCode => format!(
                            r#"{{"server":"server","session":"{session}","version":1}}"#
                        ),
                        // Residence addresses are stored in RFC 8785 canonical
                        // form: keys sorted, no whitespace.
                        ResidenceHarness::Pi => format!(
                            r#"{{"connection_epoch":1,"generation":1,"project_root":"/pi","registration_id":"reg-{session}","route":"pi_plugin","session":"{session}","v":1}}"#
                        ),
                        ResidenceHarness::Broca => {
                            r#"{"lineage":"broca-lineage","version":1}"#.to_owned()
                        }
                    },
                    epoch: 0,
                    state: ResidenceState::Live,
                },
                created_at_ms: 1,
            })
            .unwrap()
    }

    fn schedule_input(
        scope_kind: WakeScopeKind,
        scope_key: &str,
        when_kind: WakeWhenKind,
        when_expr: &str,
        one_shot: bool,
        created_by: &str,
        created_at: i64,
    ) -> CreateWakeScheduleInput {
        CreateWakeScheduleInput {
            tz: None,
            scope_kind,
            scope_key: scope_key.to_owned(),
            when_kind,
            when_expr: when_expr.to_owned(),
            condition_ref: None,
            payload_kind: WakePayloadKind::WakePrompt,
            payload_json: r#"{"prompt":"Review the scheduled checkpoint."}"#.to_owned(),
            mint_work_allowed: false,
            created_by_kind: if created_by.starts_with("agent:") {
                WakeScheduleCreator::Agent
            } else {
                WakeScheduleCreator::User
            },
            one_shot,
            created_by: created_by.to_owned(),
            now: created_at,
        }
    }

    #[test]
    fn named_zone_cron_uses_its_wall_clock_and_null_keeps_host_local() {
        let store = fresh_store();
        let anchor = timestamp(24, 23, 30);
        let mut input = schedule_input(
            WakeScopeKind::Global,
            "",
            WakeWhenKind::Cron,
            "0 9 * * *",
            false,
            "user:primary-session",
            anchor,
        );
        input.tz = Some("Asia/Tokyo".to_owned());
        let zoned = store.create_wake_schedule(&input).unwrap();
        run_schedule_pass(&store, anchor, |_| Some("/primary".to_owned())).unwrap();
        let expected = timestamp(25, 0, 0);
        assert_eq!(
            store
                .get_wake_schedule(&zoned.schedule_id)
                .unwrap()
                .unwrap()
                .next_fire_at,
            Some(expected)
        );
        assert_eq!(zoned.tz.as_deref(), Some("Asia/Tokyo"));

        input.tz = None;
        let local = store.create_wake_schedule(&input).unwrap();
        run_schedule_pass(&store, anchor, |_| Some("/primary".to_owned())).unwrap();
        assert_eq!(
            store
                .get_wake_schedule(&local.schedule_id)
                .unwrap()
                .unwrap()
                .next_fire_at,
            Some(
                CronSchedule::parse("0 9 * * *")
                    .unwrap()
                    .next_after(anchor, None)
                    .unwrap()
            )
        );
        assert_eq!(local.tz, None);
        let primary = create_agent(&store, "Primary", "primary-session", AgentRole::Head);
        run_schedule_pass(&store, expected, |_| Some("/primary".to_owned())).unwrap();
        let items = schedule_items(&store, &primary.agent_id);
        assert!(items.iter().any(|item| {
            item.source["schedule_id"] == zoned.schedule_id && item.source["due_at_ms"] == expected
        }));
    }

    #[test]
    fn named_and_host_local_cron_share_dst_candidate_check() {
        // Inspect only `next_after`, excluding helper references in tests.
        // Host-local schedules must use the same fold/gap check as named zones,
        // even when the test host uses UTC and has no DST transitions.
        let source = include_str!("schedule_driver.rs");
        let dispatch = source
            .split_once("    fn next_after(")
            .unwrap()
            .1
            .split_once("    fn matches_in_zone<")
            .unwrap()
            .0;
        assert!(dispatch.contains("self.matches_in_zone(candidate, &zone)"));
        assert!(dispatch.contains("self.matches_in_zone(candidate, &Local)"));
        assert!(!dispatch.contains("self.matches(candidate.with_timezone"));
    }

    #[test]
    fn madrid_spring_gap_fires_at_first_valid_instant() {
        let cron = CronSchedule::parse("30 2 * * *").unwrap();
        let anchor = Utc
            .with_ymd_and_hms(2026, 3, 29, 0, 59, 0)
            .single()
            .unwrap()
            .timestamp_millis();
        let expected = Utc
            .with_ymd_and_hms(2026, 3, 29, 1, 0, 0)
            .single()
            .unwrap()
            .timestamp_millis();
        let zone = chrono_tz::Europe::Madrid;
        assert!(!cron.matches_in_zone(Utc.timestamp_millis_opt(anchor).unwrap(), &zone));
        assert!(cron.matches_in_zone(Utc.timestamp_millis_opt(expected).unwrap(), &zone));
        assert_eq!(
            cron.next_after(anchor, Some("Europe/Madrid")).unwrap(),
            expected
        );
        assert_eq!(
            cron.next_after(expected, Some("Europe/Madrid")).unwrap(),
            Utc.with_ymd_and_hms(2026, 3, 30, 0, 30, 0)
                .single()
                .unwrap()
                .timestamp_millis()
        );
    }

    #[test]
    fn madrid_fall_fold_fires_only_at_first_occurrence() {
        let cron = CronSchedule::parse("30 2 * * *").unwrap();
        let anchor = Utc
            .with_ymd_and_hms(2026, 10, 25, 0, 29, 0)
            .single()
            .unwrap()
            .timestamp_millis();
        let first = Utc
            .with_ymd_and_hms(2026, 10, 25, 0, 30, 0)
            .single()
            .unwrap()
            .timestamp_millis();
        let zone = chrono_tz::Europe::Madrid;
        assert!(cron.matches_in_zone(Utc.timestamp_millis_opt(first).unwrap(), &zone));
        assert!(!cron.matches_in_zone(
            Utc.timestamp_millis_opt(first + 60 * MINUTE_MS).unwrap(),
            &zone
        ));
        assert_eq!(
            cron.next_after(anchor, Some("Europe/Madrid")).unwrap(),
            first
        );
        assert_eq!(
            cron.next_after(first, Some("Europe/Madrid")).unwrap(),
            Utc.with_ymd_and_hms(2026, 10, 26, 1, 30, 0)
                .single()
                .unwrap()
                .timestamp_millis()
        );
    }

    /// The minute-by-minute search `next_after` used before it learned to skip
    /// months, days and hours that cannot match. Kept as the reference its
    /// results must equal.
    fn minute_walk_next_after(
        cron: &CronSchedule,
        anchor_ms: i64,
        tz: Option<&str>,
    ) -> Result<i64, String> {
        let zone = tz
            .map(|raw| parse_named_zone(raw).map_err(|_| format!("unknown schedule tz {raw:?}")))
            .transpose()?;
        let first_minute = anchor_ms
            .checked_div(MINUTE_MS)
            .and_then(|minute| minute.checked_add(1))
            .and_then(|minute| minute.checked_mul(MINUTE_MS))
            .ok_or_else(|| "cron anchor is outside the supported timestamp range".to_owned())?;
        let mut candidate_ms = first_minute;
        for _ in 0..MAX_CRON_SEARCH_MINUTES {
            let candidate =
                DateTime::<Utc>::from_timestamp_millis(candidate_ms).ok_or_else(|| {
                    "cron candidate is outside the supported timestamp range".to_owned()
                })?;
            let matches = if let Some(zone) = zone {
                cron.matches_in_zone(candidate, &zone)
            } else {
                cron.matches_in_zone(candidate, &Local)
            };
            if matches {
                return Ok(candidate_ms);
            }
            candidate_ms = candidate_ms.checked_add(MINUTE_MS).ok_or_else(|| {
                "cron candidate overflowed the supported timestamp range".to_owned()
            })?;
        }
        Err("cron expression has no occurrence in the next eight years".to_owned())
    }

    fn utc_ms(year: i32, month: u32, day: u32, hour: u32, minute: u32) -> i64 {
        Utc.with_ymd_and_hms(year, month, day, hour, minute, 0)
            .single()
            .unwrap()
            .timestamp_millis()
    }

    /// Checks the skipping search against the minute walk and returns how many
    /// iterations the skipping search took.
    fn skipping_search_agrees_with_minute_walk(
        expression: &str,
        anchor_ms: i64,
        tz: Option<&str>,
    ) -> usize {
        let cron = CronSchedule::parse(expression).unwrap();
        let mut steps = 0;
        let skipping = cron.next_after_counting(anchor_ms, tz, &mut steps);
        assert_eq!(
            skipping,
            minute_walk_next_after(&cron, anchor_ms, tz),
            "{expression:?} from {anchor_ms} in {tz:?}"
        );
        assert_eq!(skipping, cron.next_after(anchor_ms, tz));
        steps
    }

    #[test]
    fn calendar_skipping_finds_the_same_next_fire_as_the_minute_walk() {
        let rows: &[(&str, i64, Option<&str>)] = &[
            // Every minute, from an anchor part-way through a minute.
            ("* * * * *", utc_ms(2026, 8, 24, 23, 30) + 17_000, None),
            (
                "* * * * *",
                utc_ms(2026, 10, 25, 0, 59),
                Some("Europe/Madrid"),
            ),
            // A yearly date.
            ("0 9 25 12 *", utc_ms(2026, 11, 20, 12, 0), None),
            (
                "0 9 25 12 *",
                utc_ms(2026, 11, 20, 12, 0),
                Some("America/New_York"),
            ),
            (
                "59 23 31 12 *",
                utc_ms(2026, 12, 1, 0, 0),
                Some("Asia/Kolkata"),
            ),
            // 29 February.
            (
                "0 0 29 2 *",
                utc_ms(2027, 12, 20, 0, 0),
                Some("Europe/Madrid"),
            ),
            // Both day fields restricted: either one suffices.
            ("30 8 13 * 5", utc_ms(2026, 8, 24, 0, 0), None),
            ("30 8 13 * 5", utc_ms(2026, 8, 24, 0, 0), Some("Asia/Tokyo")),
            (
                "0 9 1-7 * 1",
                utc_ms(2026, 8, 8, 0, 0),
                Some("Europe/Madrid"),
            ),
            // A wildcard day field: both must match.
            (
                "0 9 */1 * 1",
                utc_ms(2026, 8, 1, 0, 0),
                Some("Europe/Madrid"),
            ),
            ("0 9 */13 * 5", utc_ms(2026, 8, 1, 0, 0), None),
            // Forward clock changes: the skipped minute fires right after.
            (
                "30 2 * * *",
                utc_ms(2026, 3, 29, 0, 59),
                Some("Europe/Madrid"),
            ),
            (
                "*/20 2 * 3 0",
                utc_ms(2026, 3, 1, 0, 0),
                Some("Europe/Madrid"),
            ),
            (
                "0 2 * * *",
                utc_ms(2026, 3, 8, 6, 0),
                Some("America/New_York"),
            ),
            // Apia skipped 30 December 2011 entirely.
            (
                "0 9 30 12 *",
                utc_ms(2011, 12, 29, 0, 0),
                Some("Pacific/Apia"),
            ),
            // Backward clock changes: only the first showing of a time fires,
            // including from an anchor inside the repeated hour.
            (
                "30 2 * * *",
                utc_ms(2026, 10, 25, 0, 29),
                Some("Europe/Madrid"),
            ),
            (
                "30 2 * * *",
                utc_ms(2026, 10, 25, 1, 10),
                Some("Europe/Madrid"),
            ),
            (
                "*/15 1 * * *",
                utc_ms(2026, 11, 1, 5, 20),
                Some("America/New_York"),
            ),
        ];
        for (expression, anchor_ms, tz) in rows {
            let steps = skipping_search_agrees_with_minute_walk(expression, *anchor_ms, *tz);
            assert!(
                steps <= 1_000,
                "{expression:?} in {tz:?} took {steps} iterations"
            );
        }
    }

    #[test]
    fn calendar_skipping_crosses_years_in_few_steps() {
        // The next 29 February after 1 March 2028 is four years away.
        let leap = skipping_search_agrees_with_minute_walk(
            "0 0 29 2 *",
            utc_ms(2028, 3, 1, 0, 0),
            Some("UTC"),
        );
        assert!(leap <= 500, "29 February took {leap} iterations");
        // 31 February never occurs, which the search finds without walking
        // every minute of the eight years.
        let cron = CronSchedule::parse("0 0 31 2 *").unwrap();
        let mut steps = 0;
        assert_eq!(
            cron.next_after_counting(utc_ms(2026, 8, 24, 0, 0), None, &mut steps),
            Err("cron expression has no occurrence in the next eight years".to_owned())
        );
        assert!(steps <= 500, "31 February took {steps} iterations");
    }

    #[test]
    fn committed_cron_with_null_next_fire_is_armed_to_the_exact_next_occurrence() {
        let store = fresh_store();
        let primary = create_agent(&store, "Primary", "primary-session", AgentRole::Head);
        let created_at = local_timestamp(24, 8, 30);
        let schedule = store
            .create_wake_schedule(&schedule_input(
                WakeScopeKind::Global,
                "",
                WakeWhenKind::Cron,
                "0 9 * * *",
                false,
                "user:primary-session",
                created_at,
            ))
            .unwrap();

        let report =
            run_schedule_pass(&store, created_at, |_| Some("/primary".to_owned())).unwrap();

        assert_eq!(report.armed, 1);
        assert_eq!(report.fired, 0);
        assert_eq!(report.next_fire_at, Some(local_timestamp(24, 9, 0)));
        let armed = store
            .get_wake_schedule(&schedule.schedule_id)
            .unwrap()
            .unwrap();
        assert_eq!(armed.next_fire_at, Some(local_timestamp(24, 9, 0)));
        assert!(schedule_items(&store, &primary.agent_id).is_empty());
    }

    #[test]
    fn due_cron_mints_one_w2_fire_and_rearms_to_the_exact_next_cron_occurrence() {
        let store = fresh_store();
        let primary = create_agent(&store, "Primary", "primary-session", AgentRole::Head);
        let schedule = store
            .create_wake_schedule(&schedule_input(
                WakeScopeKind::Global,
                "",
                WakeWhenKind::Cron,
                "0 9 * * *",
                false,
                "user:primary-session",
                local_timestamp(24, 8, 30),
            ))
            .unwrap();
        let due_at = local_timestamp(24, 9, 0);
        assert!(store
            .arm_wake_schedule(&schedule.schedule_id, due_at, local_timestamp(24, 8, 31),)
            .unwrap());
        let now = local_timestamp(24, 9, 5);
        let earlier_future = local_timestamp(24, 10, 0);
        let future = store
            .create_wake_schedule(&schedule_input(
                WakeScopeKind::Global,
                "",
                WakeWhenKind::Cron,
                "0 10 * * *",
                false,
                "user:primary-session",
                local_timestamp(24, 8, 30),
            ))
            .unwrap();
        assert!(store
            .arm_wake_schedule(&future.schedule_id, earlier_future, now)
            .unwrap());

        let report = run_schedule_pass(&store, now, |_| Some("/primary".to_owned())).unwrap();

        assert_eq!(report.fired, 1);
        assert_eq!(report.next_fire_at, Some(earlier_future));
        let items = schedule_items(&store, &primary.agent_id);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].source["schedule_id"], json!(schedule.schedule_id));
        assert_eq!(items[0].source["due_at_ms"], json!(due_at));
        let rearmed = store
            .get_wake_schedule(&schedule.schedule_id)
            .unwrap()
            .unwrap();
        assert_eq!(rearmed.last_fired_at, Some(now));
        assert_eq!(rearmed.next_fire_at, Some(local_timestamp(25, 9, 0)));
    }

    #[test]
    fn arming_pass_mutation_proof_does_not_rearm_a_retired_one_shot() {
        let store = fresh_store();
        let agent = create_agent(&store, "Assistant", "agent-session", AgentRole::Assistant);
        let due_at = timestamp(24, 9, 0);
        let schedule = store
            .create_wake_schedule(&schedule_input(
                WakeScopeKind::Agent,
                &agent.agent_id,
                WakeWhenKind::Instant,
                "2026-08-24T09:00:00Z",
                true,
                &format!("agent:{}", agent.agent_id),
                timestamp(24, 8, 0),
            ))
            .unwrap();

        let first = run_schedule_pass(&store, due_at, |_| Some("/agent".to_owned())).unwrap();
        let second =
            run_schedule_pass(&store, timestamp(24, 9, 1), |_| Some("/agent".to_owned())).unwrap();

        assert_eq!(first.armed, 1);
        assert_eq!(first.fired, 1);
        assert_eq!(second.armed, 0);
        assert_eq!(second.fired, 0);
        assert_eq!(second.next_fire_at, None);
        assert_eq!(schedule_items(&store, &agent.agent_id).len(), 1);
        let retired = store
            .get_wake_schedule(&schedule.schedule_id)
            .unwrap()
            .unwrap();
        assert_eq!(retired.last_fired_at, Some(due_at));
        assert_eq!(retired.next_fire_at, None);
    }

    #[test]
    fn blocked_schedule_retries_at_backstop_without_delaying_other_occurrences() {
        let store = fresh_store();
        let moving = create_agent(&store, "Moving", "moving-session", AgentRole::Assistant);
        let ready = create_agent(&store, "Ready", "ready-session", AgentRole::Assistant);
        let wake = crate::wake_external_events::WakeExternalEvents::new();
        let due = timestamp(24, 9, 0);
        let retry = due + BACKSTOP_MS;
        let set_residence_state = |state: &str| {
            store
                .with_board_write_for_test(|conn| {
                    conn.execute(
                        "UPDATE agent SET residence_state=?2 WHERE agent_id=?1",
                        rusqlite::params![moving.agent_id, state],
                    )
                })
                .unwrap();
        };
        let one_shot = |agent: &AgentRow, when: &str| {
            store
                .create_wake_schedule(&schedule_input(
                    WakeScopeKind::Agent,
                    &agent.agent_id,
                    WakeWhenKind::Instant,
                    when,
                    true,
                    &format!("agent:{}", agent.agent_id),
                    timestamp(24, 8, 0),
                ))
                .unwrap()
        };
        let blocked = one_shot(&moving, "2026-08-24T09:00:00Z");
        one_shot(&ready, "2026-08-25T09:00:00Z");
        set_residence_state("migrating");

        let pass = |now| {
            wake.run_schedule_pass(&store, now, BACKSTOP_MS, |_| None)
                .unwrap()
        };
        let first = pass(due);
        assert_eq!(first.unroutable, 1);
        assert_eq!(first.next_fire_at, Some(retry));
        assert_eq!(
            store
                .get_wake_schedule(&blocked.schedule_id)
                .unwrap()
                .unwrap()
                .next_fire_at,
            Some(due)
        );

        // A newly created timer can trigger an early pass without retrying the
        // blocked occurrence or stretching its backoff.
        one_shot(&ready, "2026-08-24T09:01:00Z");
        let early = pass(due + 60_000);
        assert_eq!(early.fired, 1);
        assert_eq!(early.unroutable, 0);
        assert_eq!(early.next_fire_at, Some(retry));

        // A still-unroutable occurrence gets just one attempt at the deadline.
        let still_blocked = pass(retry);
        assert_eq!(still_blocked.unroutable, 1);
        assert_eq!(still_blocked.next_fire_at, Some(retry + BACKSTOP_MS));
        assert_eq!(pass(retry).unroutable, 0);

        set_residence_state("live");
        let fired_at = retry + BACKSTOP_MS;
        assert_eq!(pass(fired_at).fired, 1);
        assert_eq!(pass(fired_at).fired, 0);
        let items = schedule_items(&store, &moving.agent_id);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].source["due_at_ms"], json!(due));
    }

    #[test]
    fn due_schedules_for_gone_targets_end_once_but_missing_targets_keep_retrying() {
        let store = fresh_store();
        let deleted = create_agent(&store, "Deleted", "deleted-session", AgentRole::Assistant);
        let merged = create_agent(&store, "Merged", "merged-session", AgentRole::Assistant);
        let survivor = create_agent(&store, "Survivor", "survivor-session", AgentRole::Assistant);
        let created = timestamp(24, 8, 0);
        let due = timestamp(24, 9, 0);
        store
            .with_board_write_for_test(|conn| {
                conn.execute(
                    "UPDATE agent_identity_replica_agent
                        SET terminal_reason=CASE WHEN agent_id=?1 THEN 'deleted' ELSE 'merged' END,
                            merged_into_agent_id=CASE WHEN agent_id=?2 THEN ?3 END,
                            terminal_at_ms=?4,updated_at_ms=?4
                      WHERE agent_id IN (?1,?2)",
                    rusqlite::params![
                        deleted.agent_id,
                        merged.agent_id,
                        survivor.agent_id,
                        created
                    ],
                )
            })
            .unwrap();
        // Create the schedules after the agents are gone to model rows left by older stores.
        let schedule = |kind, key: &str, author: &str| {
            store
                .create_wake_schedule(&schedule_input(
                    kind,
                    key,
                    WakeWhenKind::Instant,
                    "2026-08-24T09:00:00Z",
                    true,
                    author,
                    created,
                ))
                .unwrap()
                .schedule_id
        };
        let gone = [
            schedule(WakeScopeKind::Agent, &deleted.agent_id, "user:someone"),
            schedule(
                WakeScopeKind::Global,
                "",
                &format!("agent:{}", merged.agent_id),
            ),
        ];
        let missing = schedule(WakeScopeKind::Agent, "agent_99999999", "user:someone");
        let wake = crate::wake_external_events::WakeExternalEvents::new();
        let timer = |id: &str| store.get_wake_schedule(id).unwrap().unwrap();
        for now in [due, due + BACKSTOP_MS] {
            let pass = wake
                .run_schedule_pass(&store, now, BACKSTOP_MS, |_| None)
                .unwrap();
            for id in &gone {
                let row = timer(id);
                assert_eq!(
                    row.failed_at,
                    Some(due),
                    "{id}: due terminal schedule did not get a failure stamp"
                );
                assert_eq!(row.next_fire_at, None);
                assert_eq!(row.last_fired_at, None);
            }
            assert_eq!(pass.fired, 0);
            assert_eq!(pass.unroutable, 1);
            assert_eq!(pass.next_fire_at, Some(now + BACKSTOP_MS));
            assert_eq!(timer(&missing).next_fire_at, Some(due));
            assert_eq!(timer(&missing).failed_at, None);
        }
    }

    #[test]
    fn invalid_stored_schedules_fail_once_without_fabricating_a_fire() {
        let store = fresh_store();
        let agent = create_agent(
            &store,
            "Unfireable",
            "unfireable-session",
            AgentRole::Assistant,
        );
        let wake = crate::wake_external_events::WakeExternalEvents::new();
        let created = timestamp(24, 8, 0);
        let impossible = store
            .create_wake_schedule(&schedule_input(
                WakeScopeKind::Agent,
                &agent.agent_id,
                WakeWhenKind::Instant,
                "2027-02-29T09:00:00Z",
                true,
                &format!("agent:{}", agent.agent_id),
                created,
            ))
            .unwrap();
        let mut promptless = schedule_input(
            WakeScopeKind::Agent,
            &agent.agent_id,
            WakeWhenKind::Interval,
            "60000",
            false,
            "user:unfireable-session",
            created,
        );
        promptless.payload_json = r#"{"text":"check in"}"#.to_owned();
        let promptless = store.create_wake_schedule(&promptless).unwrap();
        assert!(store
            .arm_wake_schedule(&promptless.schedule_id, created, created)
            .unwrap());
        let first = wake
            .run_schedule_pass(&store, created, BACKSTOP_MS, |_| None)
            .unwrap();
        assert_eq!((first.armed, first.invalid, first.fired), (0, 2, 0));
        for id in [&impossible.schedule_id, &promptless.schedule_id] {
            let row = store.get_wake_schedule(id).unwrap().unwrap();
            assert_eq!(row.failed_at, Some(created));
            assert_eq!((row.next_fire_at, row.last_fired_at), (None, None));
        }
        let second = wake
            .run_schedule_pass(&store, created + BACKSTOP_MS, BACKSTOP_MS, |_| None)
            .unwrap();
        assert_eq!((second.armed, second.invalid, second.fired), (0, 0, 0));
        assert!(schedule_items(&store, &agent.agent_id).is_empty());
    }

    /// Repro: a recurring interval is a bare millisecond count with no floor. A
    /// person's "every 60 seconds" written as `60` arms each next occurrence 60 ms
    /// after the last, and the wake owner wakes at the next fire time the pass
    /// reports, so following those wake times for one second files ~16 inbox items.
    #[test]
    fn recurring_interval_schedule_fires_at_most_once_per_second_of_passes() {
        let store = fresh_store();
        let primary = create_agent(&store, "Primary", "primary-session", AgentRole::Head);
        let created = timestamp(24, 8, 0);
        let schedule = store
            .create_wake_schedule(&schedule_input(
                WakeScopeKind::Global,
                "",
                WakeWhenKind::Interval,
                "60",
                false,
                "user:primary-session",
                created,
            ))
            .unwrap();
        let mut now = created;
        let mut report = run_schedule_pass(&store, now, |_| Some("/primary".into())).unwrap();
        let mut passes = 1;
        while let Some(next) = report.next_fire_at.filter(|next| *next <= created + 1_000) {
            now = next.max(now);
            report = run_schedule_pass(&store, now, |_| Some("/primary".into())).unwrap();
            passes += 1;
        }
        let fired = schedule_items(&store, &primary.agent_id).len();
        assert!(
            fired <= 1,
            "following the reported wake times for 1 s ran {passes} passes and filed {fired} items for schedule {}",
            schedule.schedule_id
        );
    }

    /// A stored recurring interval below the floor re-arms at the floor: the
    /// first arming and every later re-arm land at least a minute out, so the
    /// row files at most one item per minute instead of one per interval.
    #[test]
    fn recurring_interval_below_floor_rearms_at_the_floor() {
        let store = fresh_store();
        let primary = create_agent(&store, "Primary", "primary-session", AgentRole::Head);
        let created = timestamp(24, 8, 0);
        let schedule = store
            .create_wake_schedule(&schedule_input(
                WakeScopeKind::Global,
                "",
                WakeWhenKind::Interval,
                "60",
                false,
                "user:primary-session",
                created,
            ))
            .unwrap();
        let first = run_schedule_pass(&store, created, |_| Some("/primary".into())).unwrap();
        assert_eq!(first.fired, 0);
        assert_eq!(
            first.next_fire_at,
            Some(created + RECURRING_INTERVAL_FLOOR_MS),
            "a stored 60 ms recurring row arms at the floor"
        );
        let due = run_schedule_pass(&store, created + RECURRING_INTERVAL_FLOOR_MS, |_| {
            Some("/primary".into())
        })
        .unwrap();
        assert_eq!(due.fired, 1);
        let row = store
            .get_wake_schedule(&schedule.schedule_id)
            .unwrap()
            .unwrap();
        assert_eq!(
            row.next_fire_at,
            Some(created + 2 * RECURRING_INTERVAL_FLOOR_MS),
            "the next occurrence re-arms a full minute later"
        );
        assert_eq!(schedule_items(&store, &primary.agent_id).len(), 1);
    }

    /// A one-shot interval below the floor keeps its authored delay: the floor
    /// is only for schedules that repeat.
    #[test]
    fn one_shot_interval_below_floor_keeps_its_delay() {
        let store = fresh_store();
        let primary = create_agent(&store, "Primary", "primary-session", AgentRole::Head);
        let created = timestamp(24, 8, 0);
        store
            .create_wake_schedule(&schedule_input(
                WakeScopeKind::Global,
                "",
                WakeWhenKind::Interval,
                "60",
                true,
                "user:primary-session",
                created,
            ))
            .unwrap();
        let first = run_schedule_pass(&store, created, |_| Some("/primary".into())).unwrap();
        assert_eq!(first.next_fire_at, Some(created + 60));
        let due = run_schedule_pass(&store, created + 60, |_| Some("/primary".into())).unwrap();
        assert_eq!(due.fired, 1);
        assert_eq!(schedule_items(&store, &primary.agent_id).len(), 1);
    }

    #[test]
    fn failed_schedule_fire_transaction_retries_at_backstop() {
        let store = fresh_store();
        let agent = create_agent(&store, "Assistant", "agent-session", AgentRole::Assistant);
        let wake = crate::wake_external_events::WakeExternalEvents::new();
        let due = timestamp(24, 9, 0);
        let schedule = store
            .create_wake_schedule(&schedule_input(
                WakeScopeKind::Agent,
                &agent.agent_id,
                WakeWhenKind::Instant,
                "2026-08-24T09:00:00Z",
                true,
                &format!("agent:{}", agent.agent_id),
                timestamp(24, 8, 0),
            ))
            .unwrap();
        store
            .with_board_write_for_test(|conn| {
                conn.execute_batch(
                    "CREATE TRIGGER refuse_fire BEFORE UPDATE OF last_fired_at ON wake_schedule
             BEGIN SELECT RAISE(ABORT, 'fixture fire refusal'); END;",
                )
            })
            .unwrap();
        let pass = |now| {
            wake.run_schedule_pass(&store, now, BACKSTOP_MS, |_| None)
                .unwrap()
        };
        let failed = pass(due);
        assert_eq!(failed.invalid, 1);
        assert_eq!(failed.next_fire_at, Some(due + BACKSTOP_MS));
        assert!(schedule_items(&store, &agent.agent_id).is_empty());
        assert_eq!(
            store
                .get_wake_schedule(&schedule.schedule_id)
                .unwrap()
                .unwrap()
                .next_fire_at,
            Some(due)
        );

        store
            .with_board_write_for_test(|conn| conn.execute_batch("DROP TRIGGER refuse_fire"))
            .unwrap();
        assert_eq!(pass(due + 1).fired, 0);
        assert_eq!(pass(due + BACKSTOP_MS).fired, 1);
        assert_eq!(schedule_items(&store, &agent.agent_id).len(), 1);
    }

    #[test]
    fn schedules_fire_for_live_runner_written_head_residences_including_broca() {
        for (label, harness) in [
            ("opencode2", ResidenceHarness::OpenCode2),
            ("claude-code", ResidenceHarness::ClaudeCode),
            ("broca", ResidenceHarness::Broca),
        ] {
            let store = fresh_store();
            let session = if harness == ResidenceHarness::Broca {
                "alfonso:head:agent_test".to_owned()
            } else {
                format!("ses_{label}")
            };
            let head = create_agent_on(&store, label, &session, AgentRole::Head, harness);
            let created_at = timestamp(24, 6, 0);
            if harness == ResidenceHarness::Broca {
                let old = head.residence.as_ref().unwrap();
                let mut runner = old.clone();
                runner.address_json =
                    json!({"session":session,"project_root":"/broca"}).to_string();
                runner.epoch += 1;
                store
                    .set_runner_head_residence(&head.agent_id, Some(old), &runner, created_at)
                    .unwrap();
            }
            let routed =
                residence_session(store.get_agent_row(&head.agent_id).unwrap().unwrap()).unwrap();
            assert_eq!(routed.session_id, session);
            let schedule = store
                .create_wake_schedule(&schedule_input(
                    WakeScopeKind::Agent,
                    &head.agent_id,
                    WakeWhenKind::Interval,
                    &MINUTE_MS.to_string(),
                    true,
                    &format!("user:{session}"),
                    created_at,
                ))
                .unwrap();
            assert_eq!(
                run_schedule_pass(&store, created_at, |_| Some("/runner".into()))
                    .unwrap()
                    .fired,
                0
            );
            let due = run_schedule_pass(&store, created_at + MINUTE_MS, |_| Some("/runner".into()))
                .unwrap();
            assert_eq!(due.fired, 1, "{label}: {due:?}");
            assert_eq!(due.unroutable, 0, "{label}: {due:?}");
            let items = schedule_items(&store, &head.agent_id);
            assert_eq!(items.len(), 1);
            assert_eq!(items[0].source["schedule_id"], json!(schedule.schedule_id));
        }
    }

    /// A schedule for a head living on Pi fires like one on OpenCode: the wake
    /// delivery loop already reaches Pi, and the route resolver refused every
    /// Pi residence as unroutable so such schedules never fired.
    /// A legacy Broca residence without a session remains unroutable.
    #[test]
    fn schedules_fire_for_live_pi_residences_but_not_sessionless_broca() {
        let store = fresh_store();
        let pi = create_agent_on(
            &store,
            "PiHead",
            "pi-session",
            AgentRole::Head,
            ResidenceHarness::Pi,
        );
        let created_at = timestamp(24, 6, 0);
        let schedule = store
            .create_wake_schedule(&schedule_input(
                WakeScopeKind::Agent,
                &pi.agent_id,
                WakeWhenKind::Interval,
                &MINUTE_MS.to_string(),
                true,
                "user:pi-session",
                created_at,
            ))
            .unwrap();
        let armed = run_schedule_pass(&store, created_at, |_| Some("/pi".to_owned())).unwrap();
        assert_eq!(armed.fired, 0);
        let due =
            run_schedule_pass(&store, created_at + MINUTE_MS, |_| Some("/pi".to_owned())).unwrap();
        assert_eq!(due.fired, 1, "{due:?}");
        assert_eq!(due.unroutable, 0, "{due:?}");
        let items = schedule_items(&store, &pi.agent_id);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].source["schedule_id"], json!(schedule.schedule_id));
        let again = run_schedule_pass(&store, created_at + 2 * MINUTE_MS, |_| {
            Some("/pi".to_owned())
        })
        .unwrap();
        assert_eq!(again.fired, 0, "a one-shot fires once");

        let broca = create_agent_on(
            &store,
            "Worker",
            "broca-session",
            AgentRole::Head,
            ResidenceHarness::Broca,
        );
        store
            .create_wake_schedule(&schedule_input(
                WakeScopeKind::Agent,
                &broca.agent_id,
                WakeWhenKind::Interval,
                &MINUTE_MS.to_string(),
                true,
                "user:broca-session",
                created_at,
            ))
            .unwrap();
        run_schedule_pass(&store, created_at, |_| Some("/broca".to_owned())).unwrap();
        let refused = run_schedule_pass(&store, created_at + MINUTE_MS, |_| {
            Some("/broca".to_owned())
        })
        .unwrap();
        assert_eq!(refused.fired, 0, "{refused:?}");
        assert_eq!(refused.unroutable, 1, "{refused:?}");
        assert!(schedule_items(&store, &broca.agent_id).is_empty());
    }

    #[test]
    fn single_catch_up_guard_mutation_proof_fires_once_and_rearms_from_now() {
        let store = fresh_store();
        let primary = create_agent(&store, "Primary", "primary-session", AgentRole::Head);
        let interval = 30 * MINUTE_MS;
        let schedule = store
            .create_wake_schedule(&schedule_input(
                WakeScopeKind::Global,
                "",
                WakeWhenKind::Interval,
                &interval.to_string(),
                false,
                "user:primary-session",
                timestamp(24, 6, 0),
            ))
            .unwrap();
        let missed_due_at = timestamp(24, 6, 30);
        assert!(store
            .arm_wake_schedule(&schedule.schedule_id, missed_due_at, timestamp(24, 6, 1))
            .unwrap());
        let restart_now = timestamp(24, 10, 0);

        let first =
            run_schedule_pass(&store, restart_now, |_| Some("/primary".to_owned())).unwrap();
        let fires = schedule_items(&store, &primary.agent_id);
        let stale_redrive_at = restart_now + 60 * MINUTE_MS;
        let stale_input = CreateWakeFireInput {
            episode_key: None,
            origin_flow_id: None,
            origin_flow_version: None,
            claimed_kind: None,
            requested_action: None,
            action_cap: None,
            agent_id: primary.agent_id.clone(),
            source_kind: WakeSourceKind::Schedule,
            source_key: schedule.schedule_id.clone(),
            input_key: format!("{}:{missed_due_at}", schedule.schedule_id),
            user_prose: fires[0].source["full_text"].as_str().unwrap().to_owned(),
            machine_value: fires[0].source["machine_value"].clone(),
            delivery_directory: Some("/primary".to_owned()),
            delivery_action: UrgencyAction::Piggyback,
            due_at: missed_due_at,
            created_at: stale_redrive_at,
        };
        let stale = store
            .enqueue_due_wake_schedule_fire(
                &schedule.schedule_id,
                missed_due_at,
                stale_redrive_at,
                Some(stale_redrive_at + interval),
                &stale_input,
            )
            .unwrap();
        let second =
            run_schedule_pass(&store, restart_now, |_| Some("/primary".to_owned())).unwrap();

        assert_eq!(first.fired, 1);
        assert_eq!(stale, WakeScheduleFireOutcome::NotDue);
        assert_eq!(second.fired, 0);
        assert_eq!(
            fires.len(),
            1,
            "downtime produces one catch-up, never a burst"
        );
        let payload = &fires[0].source["machine_value"];
        assert_eq!(payload["late_due_at_ms"], missed_due_at);
        assert_eq!(payload["delay_ms"], restart_now - missed_due_at);
        let rearmed = store
            .get_wake_schedule(&schedule.schedule_id)
            .unwrap()
            .unwrap();
        assert_eq!(rearmed.next_fire_at, Some(restart_now + interval));
    }

    #[test]
    fn person_sleep_hold_queues_a_due_schedule_until_released() {
        use prefrontal_core_store::inbox::{
            ActivityObservation, ClaimReply, ClaimTrigger, DndLayerKey, InboxClaim, InboxTarget,
            MoveHoldOwner,
        };

        let store = fresh_store();
        let primary = create_agent(&store, "Primary", "primary-session", AgentRole::Head);
        let created = local_timestamp(24, 8, 30);
        let due = local_timestamp(24, 9, 0);
        let schedule = store
            .create_wake_schedule(&schedule_input(
                WakeScopeKind::Global,
                "",
                WakeWhenKind::Cron,
                "0 9 * * *",
                false,
                "user:primary-session",
                created,
            ))
            .unwrap();
        assert!(store
            .arm_wake_schedule(&schedule.schedule_id, due, created)
            .unwrap());
        let hold = DndLayerKey::MoveHold(primary.agent_id.clone());
        store
            .inbox_dnd_set_for(&hold, None, created, MoveHoldOwner::Person)
            .unwrap()
            .unwrap();

        let report = run_schedule_pass(&store, due, |_| Some("/primary".to_owned())).unwrap();
        assert_eq!(
            report.fired, 1,
            "Sleep holds delivery, not the schedule occurrence"
        );
        let items = schedule_items(&store, &primary.agent_id);
        assert_eq!(items.len(), 1);
        let claim = InboxClaim {
            target: InboxTarget::Head(primary.agent_id.clone()),
            candidate_ids: vec![items[0].item_id.clone()],
            trigger: ClaimTrigger::Wake,
            expected_residence_epoch: primary.residence.unwrap().epoch,
            observation: ActivityObservation {
                boot_id: "boot".into(),
                sequence: 1,
                idle: true,
                capabilities: serde_json::json!({}),
            },
            ride_only_ids: vec![],
            now_ms: due + 1,
        };
        assert_eq!(
            store.inbox_claim(&claim).unwrap(),
            ClaimReply::NothingClaimable
        );
        store
            .inbox_dnd_clear_for(&hold, due + 2, MoveHoldOwner::Person)
            .unwrap();
        let listing = store.inbox_listing(&primary.agent_id, due + 3).unwrap();
        let scheduled = listing
            .entries
            .iter()
            .find(|entry| entry.item.item_id == items[0].item_id)
            .expect("the scheduled wake must survive Sleep");
        assert!(!scheduled.held);
    }

    #[test]
    fn changed_schedule_content_files_a_new_edition_without_touching_the_legacy_fire() {
        let store = fresh_store();
        let primary = create_agent(&store, "Primary", "primary-session", AgentRole::Head);
        let schedule = store
            .create_wake_schedule(&schedule_input(
                WakeScopeKind::Global,
                "",
                WakeWhenKind::Cron,
                "0 9 * * *",
                false,
                "user:primary-session",
                local_timestamp(24, 8, 30),
            ))
            .unwrap();
        let due_at = local_timestamp(24, 9, 0);
        assert!(store
            .arm_wake_schedule(&schedule.schedule_id, due_at, local_timestamp(24, 8, 31))
            .unwrap());
        let old = store
            .seed_legacy_wake_for_test(&CreateWakeFireInput {
                episode_key: None,
                origin_flow_id: None,
                origin_flow_version: None,
                claimed_kind: None,
                requested_action: None,
                action_cap: None,
                agent_id: primary.agent_id.clone(),
                source_kind: WakeSourceKind::Schedule,
                source_key: schedule.schedule_id.clone(),
                input_key: format!("{}:{due_at}", schedule.schedule_id),
                user_prose: "Old scheduled content.".to_owned(),
                machine_value: Value::Null,
                delivery_directory: Some("/primary".to_owned()),
                delivery_action: UrgencyAction::Piggyback,
                due_at,
                created_at: due_at,
            })
            .unwrap();
        let now = local_timestamp(24, 9, 5);

        let report = run_schedule_pass(&store, now, |_| Some("/primary".to_owned())).unwrap();

        assert_eq!(report.fired, 1);
        assert_eq!(report.invalid, 0);
        let pending = schedule_items(&store, &primary.agent_id);
        assert_eq!(pending.len(), 1);
        assert_eq!(
            pending[0]
                .notice
                .idempotency_key
                .contains(&schedule.schedule_id),
            true
        );
        assert!(pending[0].source["full_text"]
            .as_str()
            .unwrap()
            .contains("Review the scheduled checkpoint."));
        // The legacy fire is not the inbox's to supersede: adoption owns
        // legacy fires, and the new edition does not touch them.
        assert_eq!(
            store
                .list_wake_fires_for_test(&primary.agent_id, None)
                .unwrap()
                .iter()
                .filter(|fire| fire.superseded_at.is_none())
                .count(),
            1
        );
        let _ = old;
    }

    #[test]
    fn delivered_schedule_edition_is_never_superseded_retroactively() {
        let (store, path) = fresh_store_with_path();
        let primary = create_agent(&store, "Primary", "primary-session", AgentRole::Head);
        let schedule = store
            .create_wake_schedule(&schedule_input(
                WakeScopeKind::Global,
                "",
                WakeWhenKind::Cron,
                "0 9 * * *",
                false,
                "user:primary-session",
                local_timestamp(24, 8, 30),
            ))
            .unwrap();
        let due_at = local_timestamp(24, 9, 0);
        assert!(store
            .arm_wake_schedule(&schedule.schedule_id, due_at, local_timestamp(24, 8, 31))
            .unwrap());
        // The due occurrence files its inbox item, which lands.
        let first = run_schedule_pass(&store, due_at, |_| Some("/primary".to_owned())).unwrap();
        assert_eq!(first.fired, 1);
        let landed = schedule_items(&store, &primary.agent_id);
        assert_eq!(landed.len(), 1);
        rusqlite::Connection::open(&path)
            .unwrap()
            .execute(
                "UPDATE inbox_item SET state='landed', landing_kind='body', notice_state='named', terminal_at_ms=?2 WHERE item_id=?1",
                rusqlite::params![landed[0].item_id, due_at + 1],
            )
            .unwrap();
        // A later pass fires the next occurrence. The landed edition is
        // never retired: inbox replacement only ever retires pending items.
        let now = local_timestamp(25, 9, 5);
        let report = run_schedule_pass(&store, now, |_| Some("/primary".to_owned())).unwrap();
        assert_eq!(report.fired, 1, "{:?}", report);
        let pending = schedule_items(&store, &primary.agent_id);
        assert_eq!(pending.len(), 1);
        assert_ne!(pending[0].item_id, landed[0].item_id);
        let all: Vec<String> = rusqlite::Connection::open(&path)
            .unwrap()
            .prepare("SELECT item_id FROM inbox_item WHERE delegated_source='schedule' AND target_id=?1 ORDER BY insert_seq")
            .unwrap()
            .query_map([primary.agent_id.as_str()], |r| r.get::<_, String>(0))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(all.len(), 2);
    }

    #[test]
    fn five_field_cron_supports_ranges_steps_and_posix_day_or_semantics() {
        let schedule = CronSchedule::parse("*/15 8-10 * * 1-5").unwrap();
        assert_eq!(
            schedule
                .next_after(local_timestamp(24, 8, 1), None)
                .unwrap(),
            local_timestamp(24, 8, 15)
        );

        let day_or = CronSchedule::parse("0 9 25 * 1").unwrap();
        assert_eq!(
            day_or.next_after(local_timestamp(24, 9, 0), None).unwrap(),
            local_timestamp(25, 9, 0)
        );
        let scalar_step = CronSchedule::parse("5/20 * * * *").unwrap();
        assert_eq!(
            scalar_step
                .next_after(local_timestamp(24, 8, 6), None)
                .unwrap(),
            local_timestamp(24, 8, 25)
        );
        assert!(CronSchedule::parse("0 9 * *").is_err());
        assert!(CronSchedule::parse("61 9 * * *").is_err());
        assert!(CronSchedule::parse("*/0 9 * * *").is_err());
    }

    #[test]
    fn an_unreadable_payload_leaves_the_prompt_out_of_the_error_that_is_logged() {
        let row = WakeScheduleRow {
            schedule_id: "schedule-1".into(),
            tz: None,
            scope_kind: WakeScopeKind::Global,
            scope_key: "global".into(),
            when_kind: WakeWhenKind::Interval,
            when_expr: "60000".into(),
            condition_ref: None,
            payload_kind: WakePayloadKind::WakePrompt,
            payload_json: json!("marker words").to_string(),
            mint_work_allowed: false,
            created_by_kind: WakeScheduleCreator::User,
            one_shot: false,
            in_flight_slot: None,
            next_fire_at: None,
            last_fired_at: None,
            failed_at: None,
            created_by: "user".into(),
            created_at: 0,
            updated_at: 0,
        };
        let error = scheduled_content(&row, 0, 0).unwrap_err();
        assert!(!error.contains("marker"), "{error}");
        assert!(error.contains("data error at line 1 column "), "{error}");
    }
}
