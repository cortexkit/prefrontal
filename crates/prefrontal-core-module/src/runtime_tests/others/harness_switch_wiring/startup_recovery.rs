use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;

static DENIED: AtomicUsize = AtomicUsize::new(0);

/// The startup scan is the only thing that restarts the driver of an app
/// harness switch left open by the previous process. One failed read of the
/// switch table (a reader-pool timeout, SQLITE_BUSY) must not leave the switch
/// undriven, and the agent's deliveries held, until the next restart.
#[tokio::test]
async fn startup_switch_recovery_survives_one_failed_read() {
    let rig = Rig::new("opencode2", false).await;
    let id = "recovery-after-failed-read";
    insert_open_switch(&rig.state.store, id);
    assert!(rig.held(), "the open switch holds the agent's deliveries");
    assert!(rig.owners.switch_calls().is_empty());

    rig.state
        .store
        .deny_sql_table_read("runner_head_harness_switch", &DENIED);
    crate::startup::spawn_harness_switch_recovery(&rig.state);
    assert!(
        eventually(|| DENIED.load(Ordering::SeqCst) > 0).await,
        "startup recovery never read the switch table"
    );
    // Let the refused pass finish before the table becomes readable again.
    tokio::time::sleep(Duration::from_millis(200)).await;
    rig.state.store.clear_sql_fault();

    rig.wait(
        "the open switch was never driven after one failed startup read",
        || rig.row(id).state == SwitchState::Aborted,
    )
    .await;
    assert!(!rig.held());
    rig.close().await;
}
