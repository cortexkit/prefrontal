use super::*;
use crate::call_keepalive::testing::Recording;
use tokio::sync::oneshot;

#[tokio::test(start_paused = true)]
async fn a_stalled_mixed_job_is_silent_and_cancel_interrupts_its_await() {
    let (entered, armed) = oneshot::channel();
    let (progress, progress_wait) = oneshot::channel();
    let (ended, stopped) = oneshot::channel();
    let wire = Arc::new(Recording::default());
    let sender = wire.clone();
    let runtime = Handle::current();
    let supervisor = tokio::spawn(async move {
        run_until_cancel(Some(sender), move || {
            runtime.block_on(async {
                let _ = entered.send(());
                let _ = progress_wait.await;
                check().unwrap();
                cancelled().await;
                let _ = ended.send(());
            })
        })
        .await
        .unwrap();
    });
    armed.await.unwrap();
    tokio::time::advance(Duration::from_secs(90)).await;
    assert!(wire.0.lock().unwrap().is_empty());

    progress.send(()).unwrap();
    let guard = std::time::Instant::now() + Duration::from_secs(5);
    while wire.0.lock().unwrap().is_empty() {
        assert!(
            std::time::Instant::now() < guard,
            "mixed job did not report a pulse at its checkpoint"
        );
        assert!(!supervisor.is_finished(), "work stopped before its pulse");
        tokio::task::yield_now().await;
    }
    supervisor.abort();
    assert!(supervisor.await.unwrap_err().is_cancelled());
    tokio::time::timeout(Duration::from_secs(1), stopped)
        .await
        .unwrap()
        .unwrap();
    tokio::time::advance(Duration::from_secs(90)).await;
    let frames = wire.0.lock().unwrap();
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].1, br#"{"kind":"keepalive"}"#);
}
