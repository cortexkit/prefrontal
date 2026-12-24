//! The quiet-hours setting and the clock times it holds.

/// The settings path of the quiet hours. They moved from `autonomy` to
/// `notices`, since they hold notices; old settings files are converted.
pub const QUIET_HOURS_PATH: &str = "/notices/quiet_hours";

pub fn parse_hhmm(value: &str) -> Option<i32> {
    let (h, m) = value.split_once(':')?;
    if h.len() != 2
        || m.len() != 2
        || !h.chars().all(|c| c.is_ascii_digit())
        || !m.chars().all(|c| c.is_ascii_digit())
    {
        return None;
    }
    let h: i32 = h.parse().ok()?;
    let m: i32 = m.parse().ok()?;
    if h > 23 || m > 59 {
        return None;
    }
    Some(h * 60 + m)
}
