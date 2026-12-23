use std::collections::VecDeque;
use std::time::Duration;

use crate::constants::{
    COLD_START_PARTICIPANTS, SIGN_ADMISSIONS_PER_WINDOW, SIGN_ADMISSION_WINDOW,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Admission {
    pub admitted_at: Duration,
    pub clamped: bool,
    pub retry_after: Duration,
}

pub trait AdmissionLimiter {
    fn admit(&mut self, requested_at: Duration) -> Admission;
}

#[derive(Debug, Clone)]
pub struct SlidingWindowLimiter {
    limit: usize,
    window: Duration,
    admissions: VecDeque<Duration>,
    last_admission: Duration,
}

impl SlidingWindowLimiter {
    pub fn normative() -> Self {
        Self {
            limit: SIGN_ADMISSIONS_PER_WINDOW,
            window: SIGN_ADMISSION_WINDOW,
            admissions: VecDeque::new(),
            last_admission: Duration::ZERO,
        }
    }

    pub fn new(limit: usize, window: Duration) -> Self {
        assert!(limit > 0, "admission limit must be non-zero");
        assert!(!window.is_zero(), "admission window must be non-zero");
        Self {
            limit,
            window,
            admissions: VecDeque::new(),
            last_admission: Duration::ZERO,
        }
    }

    fn expire_before(&mut self, at: Duration) {
        while self
            .admissions
            .front()
            .is_some_and(|oldest| at.saturating_sub(*oldest) >= self.window)
        {
            self.admissions.pop_front();
        }
    }
}

impl AdmissionLimiter for SlidingWindowLimiter {
    fn admit(&mut self, requested_at: Duration) -> Admission {
        let mut admitted_at = requested_at.max(self.last_admission);
        self.expire_before(admitted_at);
        if self.admissions.len() == self.limit {
            admitted_at = self.admissions[0] + self.window;
            self.expire_before(admitted_at);
        }
        let retry_after = admitted_at.saturating_sub(requested_at);
        self.admissions.push_back(admitted_at);
        self.last_admission = admitted_at;
        Admission {
            admitted_at,
            clamped: !retry_after.is_zero(),
            retry_after,
        }
    }
}

#[derive(Debug, Default, Clone, Copy)]
pub struct NoLimiter;

impl AdmissionLimiter for NoLimiter {
    fn admit(&mut self, requested_at: Duration) -> Admission {
        Admission {
            admitted_at: requested_at,
            clamped: false,
            retry_after: Duration::ZERO,
        }
    }
}

#[derive(Debug, Clone)]
pub struct BurstThenPacedLimiter {
    tokens: usize,
    interval: Duration,
    last_admission: Duration,
}

impl BurstThenPacedLimiter {
    pub fn rate_16_after_burst_16() -> Self {
        Self {
            tokens: 16,
            interval: Duration::from_nanos(1_000_000_000 / 16),
            last_admission: Duration::ZERO,
        }
    }
}

impl AdmissionLimiter for BurstThenPacedLimiter {
    fn admit(&mut self, requested_at: Duration) -> Admission {
        if self.tokens > 0 {
            self.tokens -= 1;
            self.last_admission = self.last_admission.max(requested_at);
            return Admission {
                admitted_at: requested_at,
                clamped: false,
                retry_after: Duration::ZERO,
            };
        }

        let admitted_at = self.last_admission.max(requested_at) + self.interval;
        self.last_admission = admitted_at;
        Admission {
            admitted_at,
            clamped: true,
            retry_after: admitted_at.saturating_sub(requested_at),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HerdRun {
    // This fixture schedules admissions; it does not connect to a bus or observe publishes.
    pub admissions: Vec<Duration>,
    pub delayed_observations: usize,
}

impl HerdRun {
    pub fn max_in_normative_window(&self) -> usize {
        max_admissions_in_window(&self.admissions, SIGN_ADMISSION_WINDOW)
    }

    pub fn passes_normative_admission_bound(&self) -> bool {
        self.admissions.len() == COLD_START_PARTICIPANTS
            && self.max_in_normative_window() <= SIGN_ADMISSIONS_PER_WINDOW
            && self.delayed_observations > 0
    }
}

pub fn run_queued_herd(limiter: &mut impl AdmissionLimiter) -> HerdRun {
    let mut admissions = Vec::with_capacity(COLD_START_PARTICIPANTS);
    let mut delayed_observations = 0;
    for _ in 0..COLD_START_PARTICIPANTS {
        let admission = limiter.admit(Duration::ZERO);
        admissions.push(admission.admitted_at);
        delayed_observations += usize::from(admission.clamped);
    }
    HerdRun {
        admissions,
        delayed_observations,
    }
}

pub fn max_admissions_in_window(admissions: &[Duration], window: Duration) -> usize {
    let mut sorted = admissions.to_vec();
    sorted.sort_unstable();
    let mut left = 0;
    let mut maximum = 0;
    for right in 0..sorted.len() {
        while sorted[right].saturating_sub(sorted[left]) >= window {
            left += 1;
        }
        maximum = maximum.max(right - left + 1);
    }
    maximum
}
