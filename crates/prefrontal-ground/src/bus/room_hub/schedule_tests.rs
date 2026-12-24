use super::*;
use prefrontal_core::rooms::{CreateRoomInput, JoinPolicy, RoomIdentity, RoomKind, RoomStore};

/// Room posts commit to the wake-resolution inputs many times a second. A
/// burst of 100 commits over five seconds starts one pass per gap, not one
/// pass per commit, and commits still start passes.
#[tokio::test(start_paused = true)]
async fn a_commit_burst_starts_one_wake_resolution_pass_per_gap() {
    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let desc = prefrontal_core_store::dev_descriptor(
        "wake-resolution-gap",
        dir.path().join("store.db").display().to_string(),
    );
    let store = Arc::new(prefrontal_core_store::open_migrated_for_tests(&desc).unwrap());
    let changes = RoomHubChanges::new(&store, RoomHubPass::WakeResolution);
    let writer = {
        let store = Arc::clone(&store);
        tokio::spawn(async move {
            for n in 0..100 {
                store
                    .create_room(
                        &RoomIdentity::new("pi", "chair"),
                        &CreateRoomInput {
                            mode: RoomKind::Channel,
                            join_policy: JoinPolicy::InviteOnly,
                            ..CreateRoomInput::meeting(&format!("room {n}"), Vec::new())
                        },
                    )
                    .unwrap();
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
    };
    let start = Instant::now();
    let mut passes = 0;
    while Instant::now() < start + Duration::from_secs(5) {
        let pass_started = Instant::now();
        passes += 1;
        changes
            .wait_after_gap(
                pass_started,
                RoomHubChanges::WAKE_RESOLUTION_GAP,
                Instant::now() + RoomHubChanges::BACKSTOP,
            )
            .await;
    }
    writer.await.unwrap();
    assert!((5..=6).contains(&passes), "{passes} passes");
}
