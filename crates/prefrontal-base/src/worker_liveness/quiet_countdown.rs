//! Countdowns that stand still during the quiet hours.

use super::worker_liveness_service_watch::{
    local_minutes_since_midnight, parse_hhmm, QuietHoursConfig,
};
use prefrontal_core_store::CountdownClock;

const MINUTE_MS: i64 = 60_000;
const DAY_MINUTES: i32 = 24 * 60;
/// Clocks change for daylight saving at a whole quarter of an hour, so a step that ends at
/// the next quarter never counts across such a change.
const QUARTER_MS: i64 = 15 * MINUTE_MS;

struct QuietWindow {
    start: i32,
    end: i32,
}

impl QuietWindow {
    /// `None` when nothing is held: no quiet hours, or ones that start and end together.
    fn of(quiet: Option<&QuietHoursConfig>) -> Result<Option<Self>, String> {
        let Some(quiet) = quiet else { return Ok(None) };
        let start = parse_hhmm(&quiet.start)
            .ok_or_else(|| format!("invalid quiet-hours start {}", quiet.start))?;
        let end = parse_hhmm(&quiet.end)
            .ok_or_else(|| format!("invalid quiet-hours end {}", quiet.end))?;
        Ok((start != end).then_some(Self { start, end }))
    }

    /// Whether `at` is inside the window, and a later time up to which that stays so.
    fn stretch(&self, at: i64) -> Result<(bool, i64), String> {
        let now = local_minutes_since_midnight(at)
            .ok_or_else(|| "could not resolve local time for quiet-hours".to_string())?;
        let quiet = if self.start < self.end {
            now >= self.start && now < self.end
        } else {
            now >= self.start || now < self.end
        };
        let turn = if quiet { self.end } else { self.start };
        let minutes = i64::from((turn - now).rem_euclid(DAY_MINUTES));
        let turn_at = at - at.rem_euclid(MINUTE_MS) + minutes * MINUTE_MS;
        let quarter_at = at - at.rem_euclid(QUARTER_MS) + QUARTER_MS;
        Ok((quiet, turn_at.min(quarter_at)))
    }
}

/// Give `act` a clock for countdowns that stand still during `quiet`. Quiet hours that can't
/// be read hold nothing.
pub fn with_countdown_clock<T>(
    quiet: Option<&QuietHoursConfig>,
    act: impl FnOnce(&CountdownClock<'_>) -> T,
) -> T {
    let left = |from: i64, until: i64| {
        countdown_left(from, until, quiet).unwrap_or_else(|_| until.saturating_sub(from).max(0))
    };
    let end = |from: i64, left: i64| {
        countdown_end(from, left, quiet).unwrap_or_else(|_| from.saturating_add(left))
    };
    act(&CountdownClock {
        left: &left,
        end: &end,
    })
}

/// When a countdown of `wait_ms` that starts at `from` ends, if it stands still during the
/// quiet hours.
pub fn countdown_end(
    from: i64,
    wait_ms: i64,
    quiet: Option<&QuietHoursConfig>,
) -> Result<i64, String> {
    let Some(window) = QuietWindow::of(quiet)? else {
        return Ok(from.saturating_add(wait_ms));
    };
    let (mut at, mut left) = (from, wait_ms);
    loop {
        let (quiet, next) = window.stretch(at)?;
        if !quiet {
            if left <= next - at {
                return Ok(at + left);
            }
            left -= next - at;
        }
        at = next;
    }
}

/// How much of a countdown that ends at `until` is left at `from`, if it stands still during
/// the quiet hours.
pub fn countdown_left(
    from: i64,
    until: i64,
    quiet: Option<&QuietHoursConfig>,
) -> Result<i64, String> {
    let Some(window) = QuietWindow::of(quiet)? else {
        return Ok(until.saturating_sub(from).max(0));
    };
    let (mut at, mut left) = (from, 0);
    while at < until {
        let (quiet, next) = window.stretch(at)?;
        let next = next.min(until);
        if !quiet {
            left += next - at;
        }
        at = next;
    }
    Ok(left)
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{Local, TimeZone};

    #[test]
    fn a_countdown_stands_still_during_the_quiet_hours() {
        let at = |day, hour, minute| {
            Local
                .with_ymd_and_hms(2026, 1, day, hour, minute, 30)
                .unwrap()
                .timestamp_millis()
        };
        let night = QuietHoursConfig {
            start: "22:00".into(),
            end: "07:00".into(),
        };
        let wait = 10 * MINUTE_MS;
        // Half a minute counts before the night and the rest after it.
        let end = countdown_end(at(15, 21, 59), wait, Some(&night)).unwrap();
        assert_eq!(end, at(16, 7, 9));
        assert_eq!(
            countdown_left(at(15, 21, 59), end, Some(&night)).unwrap(),
            wait
        );
        // One that starts during the night counts only from its end.
        assert_eq!(
            countdown_end(at(16, 3, 0), wait, Some(&night)).unwrap(),
            at(16, 7, 9) + MINUTE_MS / 2
        );
        assert_eq!(
            countdown_end(at(15, 12, 0), wait, Some(&night)).unwrap(),
            at(15, 12, 10)
        );
        assert_eq!(
            countdown_end(at(15, 21, 59), wait, None).unwrap(),
            at(15, 22, 9)
        );
    }
}
