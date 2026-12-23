use super::*;
use crate::inbox::read_metrics::measure_inbox_reads;
use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};

struct Fixture {
    _dir: crate::ScratchDir,
    path: std::path::PathBuf,
    store: AlfonsoCoreStore,
    target: InboxTarget,
}

fn fixture(label: &str) -> Fixture {
    let dir = crate::ScratchDir::new(label);
    let path = dir.join("store.db");
    let store =
        crate::open_migrated_for_tests(&crate::dev_descriptor(label, path.to_string_lossy()))
            .unwrap();
    store.with_board_write_for_test(|c| {
        c.execute("INSERT INTO machine_binding(machine_id,binding_kind,pairing_state)
            VALUES('machine','local','local')", [])?;
        c.execute("INSERT INTO agent(agent_id,name,tag,role,project_id,residence_machine_id,
            residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms)
            VALUES('head','Head','head','head','project','machine','pi',
            '{\"connection_epoch\":1,\"generation\":1,\"project_root\":\"root\",\"registration_id\":\"reg\",\"route\":\"pi_plugin\",\"session\":\"session\",\"v\":1}',1,'live',1,1)", [])?;
        Ok(())
    }).unwrap();
    Fixture {
        _dir: dir,
        path,
        store,
        target: InboxTarget::Head("head".into()),
    }
}

impl Fixture {
    /// One scope's residence read and how many times it queried SQLite.
    fn residence(&self) -> (Option<i64>, usize) {
        let (epoch, metrics) = measure_inbox_reads(|| {
            with_inbox_pass_reads(&self.store, || {
                self.store
                    .inbox_target_residence(&self.target)
                    .unwrap()
                    .map(|residence| residence.epoch)
            })
        });
        let reads = metrics
            .get(&("head:head".to_owned(), "residence"))
            .map_or(0, |metric| metric.calls);
        (epoch, reads)
    }

    fn insert_unrelated_item(&self, text: &str) {
        self.store
            .inbox_insert(
                &crate::inbox::InboxContext::core(text, Attention::Wake),
                &self.target,
                &Notice::new(text, Content::text(text), Attention::Wake),
                &[],
                1,
            )
            .unwrap()
            .unwrap();
    }
}

/// Later passes reuse a residence while none of its inputs changed, even after
/// commits to other tables, and read it again once an input changes, whether
/// this process or another connection wrote it.
#[test]
fn passes_reuse_a_residence_until_one_of_its_inputs_changes() {
    let f = fixture("inbox-residence-retained");
    assert_eq!(f.residence(), (Some(1), 1), "the first pass reads it");
    f.insert_unrelated_item("one");
    assert_eq!(f.residence(), (Some(1), 0), "an inbox write keeps it");

    f.store
        .with_board_write_for_test(|c| {
            c.execute(
                "UPDATE agent SET residence_epoch=2 WHERE agent_id='head'",
                [],
            )
        })
        .unwrap();
    assert_eq!(f.residence(), (Some(2), 1), "a residence change rereads it");
    assert_eq!(f.residence(), (Some(2), 0));

    // A connection outside this store, such as another process, places the
    // head on another computer. The persistent triggers move the token.
    let external = rusqlite::Connection::open(&f.path).unwrap();
    external
        .busy_timeout(std::time::Duration::from_secs(5))
        .unwrap();
    external
        .execute(
            "INSERT INTO entorhinal_residence(agent_id,status,epoch,observed_at_ms)
             VALUES('head','held_elsewhere',1,1)",
            [],
        )
        .unwrap();
    assert_eq!(
        f.residence(),
        (None, 1),
        "an external input write rereads it"
    );
    assert_eq!(f.residence(), (None, 0));
}

/// Without a token for every residence input, a change to the untracked table
/// could go unseen, so residences are read again on every pass.
#[test]
fn residences_are_not_retained_while_an_input_has_no_token() {
    let f = fixture("inbox-residence-untracked");
    f.store
        .with_board_write_for_test(|c| {
            c.execute(
                "DELETE FROM read_input_revision WHERE table_name='runner_head_binding'",
                [],
            )
        })
        .unwrap();
    assert_eq!(f.residence(), (Some(1), 1));
    f.insert_unrelated_item("one");
    assert_eq!(f.residence(), (Some(1), 1));
}
