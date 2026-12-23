use std::time::Duration;

pub const NATS_SERVER_MINIMUM_MAJOR: u64 = 2;
pub const NATS_SERVER_MINIMUM_MINOR: u64 = 10;
pub const DURABLE_ACK_WAIT: Duration = Duration::from_secs(30);
pub const EFFECT_MAX_DELIVERIES: i64 = 5;
pub const UNLIMITED_MAX_DELIVERIES: i64 = -1;
pub const CENSUS_HISTORY: i64 = 1;
pub const CENSUS_TTL: Duration = Duration::ZERO;
pub const COLD_START_PARTICIPANTS: usize = 32;
pub const SIGN_ADMISSIONS_PER_WINDOW: usize = 16;
pub const SIGN_ADMISSION_WINDOW: Duration = Duration::from_secs(1);
pub const SENTINEL_PERIOD: Duration = Duration::from_secs(10);
pub const SENTINEL_TIMEOUT: Duration = Duration::from_secs(2);
pub const SENTINEL_FAILURE_THRESHOLD: usize = 3;
