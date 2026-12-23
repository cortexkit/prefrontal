use super::*;
use std::sync::Mutex;

#[derive(Default)]
struct Pulses(Mutex<Vec<(Instant, Vec<u8>)>>);

#[async_trait]
impl Keepalive for Pulses {
    async fn push(&self, body: &[u8]) -> Result<(), RequestEnded> {
        self.0.lock().unwrap().push((Instant::now(), body.to_vec()));
        Ok(())
    }
}

#[tokio::test(start_paused = true)]
async fn work_checkpoints_pulse_only_while_the_work_checks_in() {
    let pulses = Pulses::default();
    let start = Instant::now();
    let mut check = Checkpoints::new(Some(&pulses));
    let deadline = start + Duration::from_secs(600);
    for n in 1..=2 {
        let wake = check.wake_by(deadline);
        assert_eq!(wake, start + n * INTERVAL);
        tokio::time::sleep_until(wake).await;
        check.checked().await.unwrap();
        check.checked().await.unwrap();
    }
    // Time passing alone cannot send a pulse during a stalled iteration.
    tokio::time::advance(3 * INTERVAL).await;
    let frames = pulses.0.lock().unwrap();
    assert_eq!(frames.len(), 2);
    for (index, (at, body)) in frames.iter().enumerate() {
        assert_eq!(*at, start + (index as u32 + 1) * INTERVAL);
        assert_eq!(body.as_slice(), br#"{"kind":"keepalive"}"#);
    }
}

#[tokio::test(start_paused = true)]
async fn request_ended_drops_the_supervised_operation() {
    struct Ended;
    #[async_trait]
    impl Keepalive for Ended {
        async fn push(&self, _: &[u8]) -> Result<(), RequestEnded> {
            Err(RequestEnded)
        }
    }

    struct DropNotice<'a>(&'a std::sync::atomic::AtomicBool);
    impl Drop for DropNotice<'_> {
        fn drop(&mut self) {
            self.0.store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }
    let dropped = std::sync::atomic::AtomicBool::new(false);
    let mut pulse = Checkpoints::new(Some(&Ended));
    let response = pulse
        .supervise(async {
            let _active = DropNotice(&dropped);
            std::future::pending::<()>().await;
        })
        .await;
    assert_eq!(response, Err(RequestEnded));
    assert!(dropped.load(std::sync::atomic::Ordering::SeqCst));
}
