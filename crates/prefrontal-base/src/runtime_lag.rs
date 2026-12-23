use std::{
    collections::VecDeque,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};

const TICK: Duration = Duration::from_millis(250);
const LAG_THRESHOLD_MS: u64 = 500;
const LOG_INTERVAL: Duration = Duration::from_secs(10);
const WINDOW: Duration = Duration::from_secs(5 * 60);

#[derive(Clone, Default)]
/// Samples scheduling delay on the owning Tokio runtime.
pub struct RuntimeLagProbe {
    inner: Arc<ProbeState>,
}

#[derive(Default)]
struct ProbeState {
    started: AtomicBool,
    #[cfg(test)]
    latest_lag_ms: AtomicU64,
    max_lag_5m_ms: AtomicU64,
    maximums: Mutex<VecDeque<(Instant, u64)>>,
}

impl RuntimeLagProbe {
    /// Start the probe with a label included in each lag message.
    pub fn start(&self, runtime_name: &'static str) {
        self.start_with_reporter(runtime_name, |line| eprintln!("{line}"));
    }

    fn start_with_reporter(
        &self,
        runtime_name: &'static str,
        report: impl Fn(String) + Send + Sync + 'static,
    ) {
        if self.inner.started.swap(true, Ordering::Relaxed) {
            return;
        }
        let probe = self.clone();
        let report = Arc::new(report);
        let first_tick = Instant::now() + TICK;
        tokio::spawn(async move {
            let mut ticks =
                tokio::time::interval_at(tokio::time::Instant::from_std(first_tick), TICK);
            ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            let mut expected = first_tick;
            let mut limiter = LagLogLimiter::default();
            loop {
                ticks.tick().await;
                let now = Instant::now();
                let lag_ms = now
                    .saturating_duration_since(expected)
                    .as_millis()
                    .min(u64::MAX as u128) as u64;
                // Start the next deadline from this wake-up so one stall does not persist.
                expected = now + TICK;
                probe.record(now, lag_ms);
                if let Some(suppressed) = limiter.report(now, lag_ms) {
                    report(lag_line(runtime_name, lag_ms, suppressed));
                }
            }
        });
    }

    /// Return the largest observed scheduling delay in the preceding five minutes.
    pub fn max_lag_5m_ms(&self) -> u64 {
        self.inner.max_lag_5m_ms.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    fn latest_lag_ms(&self) -> u64 {
        self.inner.latest_lag_ms.load(Ordering::Relaxed)
    }

    fn record(&self, now: Instant, lag_ms: u64) {
        #[cfg(test)]
        self.inner.latest_lag_ms.store(lag_ms, Ordering::Relaxed);
        let Ok(mut maximums) = self.inner.maximums.lock() else {
            return;
        };
        let cutoff = now.checked_sub(WINDOW).unwrap_or(now);
        while maximums.front().is_some_and(|(at, _)| *at < cutoff) {
            maximums.pop_front();
        }
        while maximums.back().is_some_and(|(_, value)| *value <= lag_ms) {
            maximums.pop_back();
        }
        maximums.push_back((now, lag_ms));
        self.inner.max_lag_5m_ms.store(
            maximums.front().map_or(0, |(_, value)| *value),
            Ordering::Relaxed,
        );
    }
}

#[derive(Default)]
struct LagLogLimiter {
    last_report: Option<Instant>,
    suppressed: u64,
}

impl LagLogLimiter {
    fn report(&mut self, now: Instant, lag_ms: u64) -> Option<u64> {
        if lag_ms <= LAG_THRESHOLD_MS {
            self.last_report = None;
            self.suppressed = 0;
            return None;
        }
        if self
            .last_report
            .is_some_and(|last| now.saturating_duration_since(last) < LOG_INTERVAL)
        {
            self.suppressed = self.suppressed.saturating_add(1);
            return None;
        }
        self.last_report = Some(now);
        Some(std::mem::take(&mut self.suppressed))
    }
}

fn lag_line(runtime_name: &str, lag_ms: u64, suppressed: u64) -> String {
    if suppressed == 0 {
        format!("[runtime] scheduling lag {lag_ms} ms on {runtime_name}")
    } else {
        format!(
            "[runtime] scheduling lag {lag_ms} ms on {runtime_name} (suppressed {suppressed} lines)"
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{sync::mpsc, thread};

    #[test]
    fn synchronous_stall_logs_then_recovers_but_keeps_the_five_minute_maximum() {
        let (tx, rx) = mpsc::channel();
        let probe = RuntimeLagProbe::default();
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_time()
            .build()
            .unwrap();
        runtime.block_on(async {
            probe.start_with_reporter("main runtime", move |line| {
                let _ = tx.send(line);
            });
            tokio::time::sleep(Duration::from_millis(40)).await;
            // Deliberately occupy the sole runtime worker; spawn_blocking would not test lag.
            let blocker = tokio::spawn(async {
                thread::sleep(Duration::from_millis(850));
            });
            tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    if probe.max_lag_5m_ms() > LAG_THRESHOLD_MS {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("the probe should observe the blocked runtime worker");
            blocker.await.unwrap();
            tokio::time::timeout(Duration::from_secs(2), async {
                while probe.latest_lag_ms() > LAG_THRESHOLD_MS {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("lag should return under threshold after the worker becomes idle");
            tokio::time::sleep(Duration::from_millis(300)).await;
            assert!(probe.latest_lag_ms() <= LAG_THRESHOLD_MS);
            assert!(probe.max_lag_5m_ms() > LAG_THRESHOLD_MS);
        });
        let line = rx.recv_timeout(Duration::from_secs(1)).unwrap();
        assert!(line.starts_with("[runtime] scheduling lag "), "{line}");
        assert!(line.contains("on main runtime"), "{line}");
        assert!(line.contains(" ms "), "{line}");
        assert!(
            rx.try_recv().is_err(),
            "a second lag line followed the idle period"
        );
    }

    #[test]
    fn persistent_lag_logs_at_most_once_per_ten_seconds_and_counts_suppressed_ticks() {
        let start = Instant::now();
        let mut limiter = LagLogLimiter::default();
        assert_eq!(limiter.report(start, 600), Some(0));
        assert_eq!(limiter.report(start + Duration::from_secs(1), 610), None);
        assert_eq!(limiter.report(start + Duration::from_secs(9), 620), None);
        assert_eq!(
            limiter.report(start + Duration::from_secs(10), 630),
            Some(2)
        );
        let line = lag_line("main runtime", 630, 2);
        assert_eq!(
            line,
            "[runtime] scheduling lag 630 ms on main runtime (suppressed 2 lines)"
        );
        assert_eq!(limiter.report(start + Duration::from_secs(10), 500), None);
        assert_eq!(
            limiter.report(start + Duration::from_secs(11), 650),
            Some(0)
        );
    }
}

pub fn report_outbound_call(
    operation: &str,
    elapsed: Duration,
    route_open_elapsed: Option<Duration>,
    error: Option<&str>,
) {
    let Some(line) = outbound_timing_line(operation, elapsed, route_open_elapsed, error) else {
        return;
    };
    static LIMITER: std::sync::OnceLock<Mutex<OutboundLogLimiter>> = std::sync::OnceLock::new();
    let now = Instant::now();
    let Some(mut limiter) = LIMITER.get_or_init(Default::default).lock().ok() else {
        return;
    };
    if let Some(suppressed) = limiter.report(now) {
        if suppressed == 0 {
            eprintln!("{line}");
        } else {
            eprintln!("{line} (suppressed {suppressed} similar lines)");
        }
    }
}

fn outbound_timing_line(
    operation: &str,
    elapsed: Duration,
    route_open_elapsed: Option<Duration>,
    error: Option<&str>,
) -> Option<String> {
    let timed_out = error.is_some_and(|message| {
        let message = message.to_ascii_lowercase();
        message.contains("timed out") || message.contains("timeout") || message.contains("deadline")
    });
    if elapsed < Duration::from_secs(2) && !timed_out {
        return None;
    }
    let route_open_ms = route_open_elapsed
        .map(|duration| duration.as_millis().to_string())
        .or_else(|| {
            error
                .filter(|message| message.to_ascii_lowercase().contains("route.open"))
                .map(|_| elapsed.as_millis().to_string())
        })
        .unwrap_or_else(|| "unavailable".to_string());
    Some(format!(
        "[outbound] {operation} route_open_ms={route_open_ms} written_ms=unavailable total_ms={} timed_out={timed_out}",
        elapsed.as_millis()
    ))
}

#[derive(Default)]
struct OutboundLogLimiter {
    last_report: Option<Instant>,
    suppressed: u64,
}

impl OutboundLogLimiter {
    fn report(&mut self, now: Instant) -> Option<u64> {
        if self
            .last_report
            .is_some_and(|last| now.saturating_duration_since(last) < LOG_INTERVAL)
        {
            self.suppressed = self.suppressed.saturating_add(1);
            return None;
        }
        self.last_report = Some(now);
        Some(std::mem::take(&mut self.suppressed))
    }
}

#[cfg(test)]
mod outbound_timing_tests {
    use super::outbound_timing_line;
    use std::time::Duration;

    #[test]
    fn outbound_timing_reports_available_route_open_and_unknown_write_time() {
        assert_eq!(
            outbound_timing_line(
                "session.send",
                Duration::from_millis(2_500),
                Some(Duration::from_millis(80)),
                None,
            ),
            Some("[outbound] session.send route_open_ms=80 written_ms=unavailable total_ms=2500 timed_out=false".into())
        );
        assert_eq!(
            outbound_timing_line(
                "route.select",
                Duration::from_millis(250),
                None,
                Some("route.open did not complete; request timed out"),
            ),
            Some("[outbound] route.select route_open_ms=250 written_ms=unavailable total_ms=250 timed_out=true".into())
        );
        assert_eq!(
            outbound_timing_line("route.select", Duration::from_millis(1_999), None, None),
            None
        );
        assert!(outbound_timing_line("route.select", Duration::from_secs(2), None, None).is_some());
    }
}
