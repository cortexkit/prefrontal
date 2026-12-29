use super::*;
use std::path::Path;

fn open(path: &Path) -> AlfonsoCoreStore {
    open_production_copy(path.to_str().unwrap(), AlfonsoCoreStore::open_cut_release).unwrap()
}

#[test]
fn accepted_before_say_survives_place_cut_and_undo() {
    let rig = Rig::new();
    let (entry, backup) = rig.db_entry();
    let original = rig._scratch.join("original/store.db");
    drop(open(&original));
    fs::copy(&original, &backup).unwrap();
    let live = rig.data.join("store.db");
    let store = open(&live);
    store
        .save_say_tool_reply("before-place", "{\"ok\": true}")
        .unwrap();
    drop(store);
    let entries = [entry];
    let mut input = rig.input(&entries);
    input.now = wall_now();
    let progress = Progress::default();
    let pass = rig.put_to_rest(input.run);
    assert_eq!(
        place_with(&input, &pass, &progress, true, |step| step == Step::Synced),
        Err(Refusal::CutOff)
    );
    assert_eq!(
        open(&live)
            .say_tool_reply("before-place")
            .unwrap()
            .as_deref(),
        Some("{\"ok\": true}")
    );
    assert_eq!(place(&input, &pass, &progress), Ok(Placed::Placed(Some(1))));
    let store = open(&live);
    assert_eq!(
        store.say_tool_reply("before-place").unwrap().as_deref(),
        Some("{\"ok\": true}")
    );
    assert_eq!(count_say_receipts(&live), 0);
    store
        .save_say_tool_reply("before-undo", "{\"ok\": false}")
        .unwrap();
    drop(store);
    assert_eq!(
        undo_with(&rig.data, &rig.undo, |step| step == UndoStep::Carried),
        Err(Refusal::CutOff)
    );
    assert_eq!(undo(&rig.data, &rig.undo), Ok(Undone::Undone));
    assert!(!live.with_extension("db-wal").exists());
    let store = open(&live);
    assert_eq!(
        store.say_tool_reply("before-place").unwrap().as_deref(),
        Some("{\"ok\": true}")
    );
    assert_eq!(
        store.say_tool_reply("before-undo").unwrap().as_deref(),
        Some("{\"ok\": false}")
    );
    assert_eq!(count_say_receipts(&live), 1);
}

#[test]
fn accepted_before_undo_to_older_schema_warns_and_preserves_the_saved_store() {
    let rig = Rig::new();
    let saved = rig.undo.join("data/store.db");
    drop(open(&saved));
    Connection::open(&saved)
        .unwrap()
        .execute_batch("DROP TABLE accepted_before")
        .unwrap();
    let bytes = fs::read(&saved).unwrap();
    drop(open(&rig.data.join("store.db")));
    assert_eq!(
        undo(&rig.data, &rig.undo),
        Ok(Undone::UndoneWithoutReceipts)
    );
    assert_eq!(fs::read(rig.data.join("store.db")).unwrap(), bytes);
}

fn count_say_receipts(db: &Path) -> i64 {
    Connection::open(db)
        .unwrap()
        .query_row("SELECT count(*) FROM say_tool_reply", [], |row| row.get(0))
        .unwrap()
}

fn wall_now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}
