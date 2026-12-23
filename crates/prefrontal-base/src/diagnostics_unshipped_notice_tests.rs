//! The notice an agent gets about work it finished that never reached a release,
//! from the git check to the text that is sent.

use super::*;
use crate::inbox::render::EmptyTemplateCatalog;
use crate::inbox::scheduler::{
    DeliveryOutcome, InboxAdapter, InboxObserver, InboxScheduler, NoFamilyRules, TargetActivity,
    TargetKind,
};
use prefrontal_core_store::inbox::{
    DndLayerKey, InboxAttempt, InboxItem, InboxResidence, InboxTarget, ReceiptOutcome,
};

const HOUR: i64 = 60 * 60 * 1_000;
const FOOTER: &str = "Each was settled more than 12 hours ago, but its commit is in no branch that counts as released. If it's missing there, merge it. If it landed in another form, for example squashed or reworked, restamp it with the commit that landed as merged_ref. If you dropped it on purpose, restamp it with unintegrated: true and notes. If you release from another branch, name it in \"release_branches\" in that repository's .cortexkit/prefrontal.jsonc. You get this note at most once a day, and only when something new is on the list.";

struct Observer {
    idle: bool,
}

impl InboxObserver for Observer {
    fn observe(&self, _: &InboxTarget, _: &InboxResidence) -> Option<TargetActivity> {
        Some(TargetActivity {
            idle: self.idle,
            boot_id: "boot".into(),
            sequence: 1,
            capabilities: json!({}),
        })
    }
}

struct Adapter;

impl InboxAdapter for Adapter {
    fn wire_request(&self, _: &InboxAttempt, _: &[u8]) -> Value {
        Value::Null
    }

    fn send(&self, _: &InboxAttempt) {}
}

struct Rig {
    fixture: Fixture,
    state: State,
}

impl Rig {
    fn new(label: &str) -> Self {
        let fixture = Fixture::new(label);
        git(&fixture.repo, &["switch", "-q", "main"]);
        for agent in ["agent_a", "agent_b", "agent_retired", "agent_away"] {
            fixture
                .store
                .register_inbox_test_head(agent, "pi", &format!("ses_{agent}"))
                .unwrap();
        }
        Self {
            fixture,
            state: State::default(),
        }
    }

    fn sql(&self, sql: &str) {
        Connection::open(&self.fixture.db)
            .unwrap()
            .execute_batch(sql)
            .unwrap();
    }

    fn repo(&self, name: &str) -> PathBuf {
        let repo = self.fixture.repo.with_file_name(name);
        std::fs::create_dir_all(&repo).unwrap();
        git(&repo, &["init", "-q", "-b", "main"]);
        git(&repo, &["commit", "--allow-empty", "-qm", "base"]);
        repo
    }

    /// Commit on a branch of its own and settle an item on that commit.
    fn settle(&self, repo: &Path, id: &str, owner: Option<&str>, at: i64) -> String {
        git(repo, &["switch", "-qc", &format!("work/{id}"), "main"]);
        std::fs::write(repo.join(id), "delivery\n").unwrap();
        git(repo, &["add", id]);
        git(repo, &["commit", "-qm", id]);
        let commit = git(repo, &["rev-parse", "HEAD"]);
        git(repo, &["switch", "-q", "main"]);
        self.record(id, owner, &commit, repo, at);
        commit
    }

    fn record(&self, id: &str, owner: Option<&str>, commit: &str, repo: &Path, at: i64) {
        let conn = Connection::open(&self.fixture.db).unwrap();
        conn.execute(
            "INSERT INTO work_items(id,type,title,status,created_at,updated_at,merged_ref)
             VALUES(?1,'task','Title '||?1,'done',?2,?2,?3)",
            params![id, at, commit],
        )
        .unwrap();
        self.fixture
            .settlement(&conn, id, at, true, &repo.to_string_lossy());
        if let Some(owner) = owner {
            conn.execute(
                "INSERT INTO work_owner(kind,id,agent_id,created_at) VALUES('item',?1,?2,1)",
                params![id, owner],
            )
            .unwrap();
        }
    }

    fn ship(&self, repo: &Path, id: &str) {
        let branch = format!("work/{id}");
        git(repo, &["merge", "-q", "--no-ff", "--no-edit", &branch]);
    }

    fn sweep(&self, now: i64) {
        self.fixture.refresh(&self.state, now);
    }

    fn scheduler(&self, idle: bool) -> InboxScheduler {
        InboxScheduler::new(
            Arc::clone(&self.fixture.store),
            Arc::new(Observer { idle }),
            Arc::new(EmptyTemplateCatalog),
            Arc::new(NoFamilyRules),
        )
        .with_adapter(TargetKind::Head, "pi", Arc::new(Adapter))
    }

    /// The notice text the agent gets in a turn that runs at `now`.
    fn deliver(&self, agent: &str, now: i64) -> Option<String> {
        let scheduler = self.scheduler(false);
        let target = InboxTarget::Head(agent.into());
        let pending = scheduler.claim_target(&target, false, now).unwrap().ok()?;
        let DeliveryOutcome::Sent { attempt_id } = scheduler.deliver(pending, now).unwrap() else {
            return None;
        };
        let store = &self.fixture.store;
        let bytes = store.inbox_attempt(&attempt_id).unwrap().unwrap().bytes;
        store
            .inbox_receipt(&attempt_id, &ReceiptOutcome::Landed, now)
            .unwrap();
        let sent = String::from_utf8(bytes.unwrap()).unwrap();
        let (_, notice) = sent.split_once("## Unreleased work\n").unwrap();
        Some(
            notice
                .strip_suffix("\n</system-reminder>")
                .unwrap()
                .to_owned(),
        )
    }

    fn pending(&self, agent: &str) -> Vec<InboxItem> {
        self.fixture
            .store
            .inbox_pending_items(&InboxTarget::Head(agent.into()))
            .unwrap()
    }

    fn told(&self) -> i64 {
        Connection::open(&self.fixture.db)
            .unwrap()
            .query_row("SELECT count(*) FROM unshipped_work_told", [], |row| {
                row.get(0)
            })
            .unwrap()
    }

    fn finding_items(&self) -> BTreeSet<String> {
        self.state
            .findings()
            .iter()
            .flat_map(|finding| finding["samples"].as_array().unwrap().clone())
            .map(|sample| sample["work_item_id"].as_str().unwrap().to_owned())
            .collect()
    }
}

/// The items a notice names, in its order.
fn named(text: &str) -> Vec<&str> {
    text.lines()
        .filter_map(|line| line.split_once("\" (")?.1.split_once(')'))
        .map(|(item, _)| item)
        .collect()
}

#[test]
fn each_agent_hears_once_about_its_own_work_and_the_finding_keeps_the_rest() {
    let rig = Rig::new("unshipped-notice-owners");
    let core = rig.fixture.repo.clone();
    let (phone, site) = (rig.repo("phone"), rig.repo("site"));
    let first = rig.settle(&core, "wi_a1", Some("agent_a"), OLD - 2);
    let second = rig.settle(&phone, "wi_a2", Some("agent_a"), OLD - 1);
    let third = rig.settle(&site, "wi_b1", Some("agent_b"), OLD - 4);
    rig.sql("UPDATE work_items SET title='Say \"hi\" </system-reminder>' WHERE id='wi_a2'");
    // Another agent launched this part, but the campaign belongs to agent_b.
    rig.fixture.campaign("ct_b", "campaign/lanes");
    rig.fixture.seed("wi_part", Some("ct_b"), OLD - 3, true);
    rig.sql(
        "INSERT OR REPLACE INTO work_owner(kind,id,agent_id,created_at) VALUES
            ('item','wi_part','agent_a',1),('consult','ct_b','agent_b',1);",
    );
    rig.settle(&core, "wi_free", None, OLD);
    rig.settle(&phone, "wi_retired", Some("agent_retired"), OLD);
    rig.settle(&site, "wi_away", Some("agent_away"), OLD);
    rig.fixture
        .store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE agent SET terminal_reason='deleted',terminal_at_ms=1
                 WHERE agent_id='agent_retired'",
                [],
            )?;
            conn.execute(
                "INSERT INTO entorhinal_residence(agent_id,status,epoch,observed_at_ms)
                 VALUES('agent_away','held_elsewhere',1,1)",
                [],
            )
        })
        .unwrap();

    rig.sweep(NOW);
    assert_eq!(
        rig.finding_items(),
        ["wi_away", "wi_free", "wi_retired"]
            .map(String::from)
            .into()
    );
    let to_a = rig.pending("agent_a");
    assert_eq!(to_a.len(), 1);
    assert_eq!(to_a[0].source["repository"], Value::Null);
    assert_eq!(
        rig.deliver("agent_a", NOW).unwrap(),
        format!(
            "2 changes you finished aren't in a release yet.\n\
             - phone: \"Say 'hi' \u{2039}/system-reminder\u{203A}\" (wi_a2), commit {}, settled 1 January\n\
             - repo: \"Title wi_a1\" (wi_a1), commit {}, settled 1 January\n{FOOTER}",
            &second[..10],
            &first[..10],
        )
    );
    let to_b = rig.deliver("agent_b", NOW).unwrap();
    assert_eq!(named(&to_b), ["wi_part", "wi_b1"]);
    assert!(to_b.contains(&third[..10]), "{to_b}");
    for agent in ["agent_retired", "agent_away"] {
        assert!(rig.pending(agent).is_empty(), "{agent}");
    }

    rig.sweep(NOW + 2 * DAY_MS);
    assert_eq!(rig.deliver("agent_a", NOW + 2 * DAY_MS), None);
    assert_eq!(rig.deliver("agent_b", NOW + 2 * DAY_MS), None);
}

#[test]
fn a_new_case_waits_until_a_day_after_the_last_notice() {
    let rig = Rig::new("unshipped-notice-daily");
    let repo = rig.fixture.repo.clone();
    rig.settle(&repo, "wi_first", Some("agent_a"), OLD);
    rig.sweep(NOW);
    let text = rig.deliver("agent_a", NOW).unwrap();
    assert!(
        text.starts_with("1 change you finished isn't in a release yet.\n- repo: "),
        "{text}"
    );

    rig.settle(&repo, "wi_second", Some("agent_a"), OLD + HOUR);
    for now in [NOW + HOUR, NOW + DAY_MS - 1] {
        rig.sweep(now);
        assert_eq!(rig.deliver("agent_a", now), None);
    }
    rig.sweep(NOW + DAY_MS);
    let text = rig.deliver("agent_a", NOW + DAY_MS).unwrap();
    assert_eq!(named(&text), ["wi_second"]);
}

#[test]
fn a_waiting_notice_takes_in_new_cases_only_after_a_day() {
    let rig = Rig::new("unshipped-notice-waiting");
    let repo = rig.fixture.repo.clone();
    rig.settle(&repo, "wi_first", Some("agent_a"), OLD);
    rig.settle(&repo, "wi_shipped", Some("agent_a"), OLD);
    rig.sweep(NOW);
    rig.settle(&repo, "wi_second", Some("agent_a"), OLD + HOUR);
    // Taking a shipped case out doesn't restart the day.
    rig.ship(&repo, "wi_shipped");
    rig.sweep(NOW + HOUR);
    assert_eq!(
        rig.pending("agent_a")[0].source["cases"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    rig.sweep(NOW + DAY_MS);
    assert_eq!(rig.pending("agent_a").len(), 1);
    let text = rig.deliver("agent_a", NOW + DAY_MS).unwrap();
    assert_eq!(named(&text), ["wi_second", "wi_first"]);
}

#[test]
fn a_case_shipped_before_delivery_leaves_the_waiting_notice() {
    let rig = Rig::new("unshipped-notice-shipped");
    let repo = rig.fixture.repo.clone();
    rig.settle(&repo, "wi_shipped", Some("agent_a"), OLD);
    rig.settle(&repo, "wi_stays", Some("agent_a"), OLD);
    rig.sweep(NOW);
    rig.ship(&repo, "wi_shipped");
    rig.sweep(NOW + HOUR);
    let text = rig.deliver("agent_a", NOW + HOUR).unwrap();
    assert_eq!(named(&text), ["wi_stays"]);
    assert_eq!(rig.told(), 1, "the shipped case is no longer recorded");
}

#[test]
fn nothing_is_delivered_when_every_case_has_shipped() {
    let rig = Rig::new("unshipped-notice-all-shipped");
    let repo = rig.fixture.repo.clone();
    rig.settle(&repo, "wi_shipped", Some("agent_a"), OLD);
    rig.sweep(NOW);
    assert_eq!(rig.pending("agent_a").len(), 1);
    rig.ship(&repo, "wi_shipped");
    rig.sweep(NOW + HOUR);
    assert!(rig.pending("agent_a").is_empty());
    assert_eq!(rig.deliver("agent_a", NOW + HOUR), None);
    // The agent heard nothing yet, so a new case needn't wait out the day.
    rig.settle(&repo, "wi_next", Some("agent_a"), OLD + HOUR);
    rig.sweep(NOW + 2 * HOUR);
    let text = rig.deliver("agent_a", NOW + 2 * HOUR).unwrap();
    assert_eq!(named(&text), ["wi_next"]);
}

#[test]
fn a_restamp_drops_the_waiting_notice_before_the_next_sweep() {
    let rig = Rig::new("unshipped-notice-restamped");
    let repo = rig.fixture.repo.clone();
    rig.settle(&repo, "wi_dropped", Some("agent_a"), OLD);
    rig.settle(&repo, "wi_stays", Some("agent_a"), OLD);
    rig.sweep(NOW);
    rig.sql(
        "INSERT INTO work_stamp_correction(item_id,old_ref,new_ref,reason,restamped_at)
         VALUES('wi_dropped','old',NULL,'dropped on purpose',2)",
    );
    assert_eq!(rig.deliver("agent_a", NOW + 1), None);
    rig.sweep(NOW + 2);
    let text = rig.deliver("agent_a", NOW + 2).unwrap();
    assert_eq!(named(&text), ["wi_stays"]);
}

#[test]
fn a_case_that_ships_after_the_claim_is_not_sent() {
    let rig = Rig::new("unshipped-notice-claimed");
    let repo = rig.fixture.repo.clone();
    rig.settle(&repo, "wi_shipped", Some("agent_a"), OLD);
    rig.settle(&repo, "wi_stays", Some("agent_a"), OLD);
    rig.sweep(NOW);
    let scheduler = rig.scheduler(false);
    let claimed = scheduler
        .claim_target(&InboxTarget::Head("agent_a".into()), false, NOW)
        .unwrap()
        .unwrap();
    rig.ship(&repo, "wi_shipped");
    rig.sweep(NOW + 1);
    let outcome = scheduler.deliver(claimed, NOW + 2).unwrap();
    assert!(
        !matches!(outcome, DeliveryOutcome::Sent { .. }),
        "{outcome:?}"
    );
    rig.sweep(NOW + 3);
    let text = rig.deliver("agent_a", NOW + 3).unwrap();
    assert_eq!(named(&text), ["wi_stays"]);
}

#[test]
fn a_new_commit_for_a_told_item_is_a_new_case() {
    let rig = Rig::new("unshipped-notice-new-commit");
    let repo = rig.fixture.repo.clone();
    rig.settle(&repo, "wi_again", Some("agent_a"), OLD);
    rig.sweep(NOW);
    rig.deliver("agent_a", NOW).unwrap();
    git(&repo, &["switch", "-qc", "work/second", "main"]);
    let commit = rig.fixture.commit_file("second", "second delivery\n");
    git(&repo, &["switch", "-q", "main"]);
    rig.sql(&format!(
        "UPDATE work_items SET merged_ref='{commit}' WHERE id='wi_again'"
    ));
    rig.sweep(NOW + DAY_MS);
    let text = rig.deliver("agent_a", NOW + DAY_MS).unwrap();
    assert_eq!(named(&text), ["wi_again"]);
    assert!(text.contains(&commit[..10]), "{text}");
    assert_eq!(rig.told(), 1, "the earlier commit is no longer recorded");
}

#[test]
fn a_restart_before_delivery_neither_repeats_nor_loses_the_notice() {
    let mut rig = Rig::new("unshipped-notice-restart");
    let repo = rig.fixture.repo.clone();
    rig.settle(&repo, "wi_first", Some("agent_a"), OLD);
    // The notice and its mark are one write: when either fails, neither stays.
    for table in ["unshipped_work_told", "inbox_item"] {
        rig.sql(&format!(
            "CREATE TRIGGER fail_write BEFORE INSERT ON {table}
             BEGIN SELECT RAISE(ABORT,'the write failed'); END"
        ));
        rig.sweep(NOW);
        assert!(rig.pending("agent_a").is_empty(), "{table}");
        assert_eq!(rig.told(), 0, "{table}");
        rig.sql("DROP TRIGGER fail_write");
    }
    rig.sweep(NOW);
    let written = rig.pending("agent_a");
    assert_eq!(written.len(), 1);
    rig.state = State::default();
    rig.sweep(NOW + HOUR);
    assert_eq!(rig.pending("agent_a"), written);
    let text = rig.deliver("agent_a", NOW + HOUR).unwrap();
    assert_eq!(named(&text), ["wi_first"]);
    rig.state = State::default();
    rig.sweep(NOW + 2 * DAY_MS);
    assert_eq!(rig.deliver("agent_a", NOW + 2 * DAY_MS), None);
}

#[test]
fn sleep_and_do_not_disturb_hold_the_notice() {
    let rig = Rig::new("unshipped-notice-sleep");
    let repo = rig.fixture.repo.clone();
    rig.settle(&repo, "wi_a", Some("agent_a"), OLD);
    rig.settle(&repo, "wi_b", Some("agent_b"), OLD);
    let store = &rig.fixture.store;
    let sleep = DndLayerKey::MoveHold("agent_a".into());
    let until = NOW + 3 * DAY_MS;
    store.inbox_dnd_set(&sleep, until, NOW).unwrap().unwrap();
    store
        .inbox_dnd_set(&DndLayerKey::UserAgent("agent_b".into()), until, NOW)
        .unwrap()
        .unwrap();
    rig.sweep(NOW);
    for agent in ["agent_a", "agent_b"] {
        assert_eq!(rig.deliver(agent, NOW + 1), None, "{agent}");
        assert_eq!(rig.pending(agent).len(), 1, "{agent}");
    }
    let woke = NOW + 30 * HOUR;
    store.inbox_dnd_clear(&sleep, woke).unwrap();
    let text = rig.deliver("agent_a", woke).unwrap();
    assert_eq!(named(&text), ["wi_a"]);

    // The day counts from when the agent got the notice, not from before Sleep.
    rig.settle(&repo, "wi_next", Some("agent_a"), OLD);
    rig.sweep(woke + HOUR);
    assert_eq!(rig.deliver("agent_a", woke + HOUR), None);
    rig.sweep(woke + DAY_MS);
    let text = rig.deliver("agent_a", woke + DAY_MS).unwrap();
    assert_eq!(named(&text), ["wi_next"]);
}

#[test]
fn the_notice_never_starts_a_turn() {
    let rig = Rig::new("unshipped-notice-ride");
    let repo = rig.fixture.repo.clone();
    rig.settle(&repo, "wi_first", Some("agent_a"), OLD);
    rig.sweep(NOW);
    let idle = rig.scheduler(true);
    assert_eq!(idle.run_pass(NOW + HOUR).unwrap().sent, 0);
    assert_eq!(rig.pending("agent_a").len(), 1);
}

#[test]
fn all_cases_a_first_start_finds_make_one_notice() {
    let mut rig = Rig::new("unshipped-notice-first-start");
    let repo = rig.fixture.repo.clone();
    let commit = rig.fixture.merged_ref.clone();
    for index in 0..=PASS_LIMIT {
        rig.record(
            &format!("wi_{index:03}"),
            Some("agent_a"),
            &commit,
            &repo,
            OLD,
        );
    }
    rig.sweep(NOW);
    assert!(
        rig.pending("agent_a").is_empty(),
        "one row isn't checked yet"
    );
    rig.sweep(NOW + 1);
    let written = rig.pending("agent_a");
    assert_eq!(written.len(), 1);
    assert_eq!(written[0].source["repository"], "repo");
    let text = rig.deliver("agent_a", NOW + 1).unwrap();
    assert!(
        text.starts_with("201 changes you finished aren't in a release yet.\n"),
        "{text}"
    );
    let named = named(&text);
    assert_eq!(named.len(), 10);
    assert_eq!((named[0], named[9]), ("wi_200", "wi_191"));
    assert!(text.contains("\n- and 191 more\nEach was"), "{text}");
    // After a restart, a row the first pass hasn't read yet hasn't left the list.
    rig.state = State::default();
    rig.sweep(NOW + 2);
    assert_eq!(rig.told(), 201);
    rig.sweep(NOW + 3);
    rig.sweep(NOW + 2 * DAY_MS);
    assert_eq!(rig.deliver("agent_a", NOW + 2 * DAY_MS), None);
}

#[test]
fn a_repository_that_cannot_be_read_does_not_repeat_its_cases() {
    let rig = Rig::new("unshipped-notice-unreadable");
    let phone = rig.repo("phone");
    rig.settle(&phone, "wi_first", Some("agent_a"), OLD);
    rig.sweep(NOW);
    rig.deliver("agent_a", NOW).unwrap();
    let away = phone.with_file_name("phone-away");
    std::fs::rename(&phone, &away).unwrap();
    rig.sweep(NOW + HOUR);
    assert_eq!(rig.told(), 1);
    std::fs::rename(&away, &phone).unwrap();
    rig.sweep(NOW + 2 * DAY_MS);
    assert_eq!(rig.deliver("agent_a", NOW + 2 * DAY_MS), None);
}
