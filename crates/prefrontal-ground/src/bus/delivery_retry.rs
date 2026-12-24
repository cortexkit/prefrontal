use std::time::Duration;

/// Deliveries of an announcement whose event cannot be found before it is
/// given up as `body_absent`. The stream redelivers without limit, so the
/// consumer counts deliveries itself.
pub const BODY_ABSENT_DELIVERY_LIMIT: u64 = 5;
const BACKOFF_FLOOR: Duration = Duration::from_secs(1);
const BACKOFF_CEILING: Duration = Duration::from_secs(300);

/// The delay before redelivering an announcement that has been delivered
/// `delivery_count` times: doubling from one second, capped at five minutes.
pub fn backoff(delivery_count: u64) -> Duration {
    let exponent = delivery_count.saturating_sub(1).min(16) as u32;
    BACKOFF_FLOOR
        .saturating_mul(2u32.saturating_pow(exponent))
        .min(BACKOFF_CEILING)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bus_room_backoff_doubles_from_one_second_to_five_minutes() {
        assert_eq!(backoff(1), Duration::from_secs(1));
        assert_eq!(backoff(2), Duration::from_secs(2));
        assert_eq!(backoff(4), Duration::from_secs(8));
        assert_eq!(backoff(9), Duration::from_secs(256));
        assert_eq!(backoff(10), Duration::from_secs(300));
        assert_eq!(backoff(u64::MAX), Duration::from_secs(300));
    }
}
