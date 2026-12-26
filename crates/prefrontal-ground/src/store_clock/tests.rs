use super::*;
use prefrontal_core::manager::ManagerTaskStore;
use prefrontal_test_support::{copy_store_for_restart, ScratchDir};

const T0: i64 = 1_790_000_000_000;
const HOUR: i64 = 3_600_000;

struct Rig {
    dir: ScratchDir,
    store: AlfonsoCoreStore,
}

impl Rig {
    fn new() -> Self {
        let dir = ScratchDir::new("store-clock");
        let store =
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "store-clock",
                dir.join("store.db").to_string_lossy(),
            ))
            .unwrap();
        Self { dir, store }
    }

    fn read(&self, computer: &str, now: i64) -> StoreClock {
        self.read_from(&self.store, computer, now)
    }

    fn read_from(&self, store: &AlfonsoCoreStore, computer: &str, now: i64) -> StoreClock {
        StoreClock::read(store, &self.dir, Some(computer), now).unwrap()
    }

    /// The store as a backup made now would hold it.
    fn copy(&self) -> AlfonsoCoreStore {
        copy_store_for_restart(&self.dir.join("store.db"), "store-clock")
    }

    fn commit(&self, key: &str, now: i64) {
        self.store.save_module_config(key, "1", now).unwrap();
    }
}

#[test]
fn the_first_start_and_an_ordinary_restart_are_no_older_store() {
    let rig = Rig::new();
    let first = rig.read("a", T0);
    assert_eq!(first.went_back(), None);
    first.note(&rig.store, T0).unwrap();
    assert_eq!(rig.read("a", T0 + HOUR).went_back(), None);
}

#[test]
fn a_store_behind_its_file_went_back_until_the_file_is_written_anew() {
    let rig = Rig::new();
    let clock = rig.read("a", T0);
    clock.note(&rig.store, T0).unwrap();
    let older = rig.copy();
    rig.commit("later", T0 + HOUR);
    clock.note(&rig.store, T0 + HOUR).unwrap();

    let expected = Some(WentBack {
        from: T0,
        to: T0 + HOUR,
    });
    assert_eq!(
        rig.read_from(&older, "a", T0 + 2 * HOUR).went_back(),
        expected
    );
    // A stop before the repairs are done finds the same again.
    let back = rig.read_from(&older, "a", T0 + 3 * HOUR);
    assert_eq!(back.went_back(), expected);
    back.note(&older, T0 + 3 * HOUR).unwrap();
    assert_eq!(rig.read_from(&older, "a", T0 + 4 * HOUR).went_back(), None);
}

#[test]
fn a_store_that_lost_under_five_minutes_did_not_go_back() {
    let rig = Rig::new();
    let clock = rig.read("a", T0);
    clock.note(&rig.store, T0).unwrap();
    let older = rig.copy();
    rig.commit("later", T0 + 1);
    clock.note(&rig.store, T0 + POWER_LOSS_MS - 1).unwrap();
    assert_eq!(rig.read_from(&older, "a", T0 + HOUR).went_back(), None);
}

#[test]
fn a_store_with_a_time_but_no_file_was_put_back() {
    let rig = Rig::new();
    rig.read("a", T0).note(&rig.store, T0).unwrap();
    std::fs::remove_file(rig.dir.join(FILE_NAME)).unwrap();
    assert_eq!(
        rig.read("a", T0 + HOUR).went_back(),
        Some(WentBack {
            from: T0,
            to: T0 + HOUR
        })
    );
}

#[test]
fn a_store_of_another_computer_was_put_back() {
    let rig = Rig::new();
    rig.read("a", T0).note(&rig.store, T0).unwrap();
    assert_eq!(
        rig.read("b", T0 + HOUR).went_back(),
        Some(WentBack {
            from: T0,
            to: T0 + HOUR
        })
    );
}

#[test]
fn a_store_without_a_computer_counts_as_this_computers() {
    let rig = Rig::new();
    let unnamed = StoreClock::read(&rig.store, &rig.dir, None, T0).unwrap();
    unnamed.note(&rig.store, T0).unwrap();
    assert_eq!(rig.read("a", T0 + HOUR).went_back(), None);
}

/// The time is itself a commit. It must not be the reason to write the next one.
#[test]
fn an_idle_store_is_left_alone() {
    let rig = Rig::new();
    let clock = rig.read("a", T0);
    clock.note(&rig.store, T0).unwrap();
    clock.note(&rig.store, T0 + HOUR).unwrap();
    assert_eq!(rig.store.store_time().unwrap().unwrap().at, T0);
    rig.commit("later", T0 + HOUR);
    clock.note(&rig.store, T0 + 2 * HOUR).unwrap();
    assert_eq!(rig.store.store_time().unwrap().unwrap().at, T0 + 2 * HOUR);
}
