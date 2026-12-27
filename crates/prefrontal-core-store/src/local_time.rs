//! Moments as the person's own clock shows them, for text that the person reads.

use chrono::{DateTime, Local, TimeZone};

/// `at` in the computer's time zone: `14:30` on the day of `now`, and with the weekday on another
/// day, as in `Friday 14:30`. A weekday alone would mislead a week or more away, so the date
/// joins it there.
pub fn local_time(at: i64, now: i64) -> String {
    time_in(&Local, at, now)
}

/// `at` in the computer's time zone, always with its day: `27 Dec, 14:30`, and in another year
/// than `now`'s `2 Jan 2027, 00:00`. For a notice's text beside its `words`: a reader of those
/// writes the moment in exactly this form.
pub fn dated_time(at: i64, now: i64) -> String {
    dated_in(&Local, at, now)
}

fn dated_in<Z: TimeZone>(zone: &Z, at: i64, now: i64) -> String
where
    Z::Offset: std::fmt::Display,
{
    use chrono::Datelike;
    let moment = |ms| DateTime::from_timestamp_millis(ms).map(|time| time.with_timezone(zone));
    let (Some(time), Some(today)) = (moment(at), moment(now)) else {
        return at.to_string();
    };
    let format = if time.year() == today.year() {
        "%-d %b, %H:%M"
    } else {
        "%-d %b %Y, %H:%M"
    };
    time.format(format).to_string()
}

fn time_in<Z: TimeZone>(zone: &Z, at: i64, now: i64) -> String
where
    Z::Offset: std::fmt::Display,
{
    let moment = |ms| DateTime::from_timestamp_millis(ms).map(|time| time.with_timezone(zone));
    let (Some(time), Some(today)) = (moment(at), moment(now)) else {
        return at.to_string();
    };
    let days = (time.date_naive() - today.date_naive()).num_days().abs();
    let format = match days {
        0 => "%H:%M",
        1..=6 => "%A %H:%M",
        _ => "%A %-d %B %H:%M",
    };
    time.format(format).to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono_tz::Europe::Berlin;

    #[test]
    fn a_moment_reads_as_the_clock_on_the_wall_and_names_another_day() {
        let at = |text: &str| {
            DateTime::parse_from_rfc3339(text)
                .unwrap()
                .timestamp_millis()
        };
        let now = at("2026-12-29T22:30:00Z");
        for (moment, read) in [
            ("2026-12-29T08:12:00Z", "09:12"),
            // Already the next day in Berlin, though not in UTC.
            ("2026-12-29T23:05:00Z", "Wednesday 00:05"),
            ("2027-01-01T08:00:00Z", "Friday 09:00"),
            ("2027-01-05T08:00:00Z", "Tuesday 5 January 09:00"),
        ] {
            assert_eq!(time_in(&Berlin, at(moment), now), read);
        }
        for (moment, read) in [
            ("2026-12-29T08:12:00Z", "29 Dec, 09:12"),
            ("2026-12-31T23:05:00Z", "1 Jan 2027, 00:05"),
        ] {
            assert_eq!(dated_in(&Berlin, at(moment), now), read);
        }
    }
}
