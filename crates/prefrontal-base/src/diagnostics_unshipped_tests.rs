use super::*;
use crate::diagnostics_findings::{self, Inputs};
use prefrontal_core::manager::ManagerTaskStore;
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};
use rusqlite::{params, Connection};
use std::path::{Path, PathBuf};
use std::sync::Arc;

#[path = "diagnostics_unshipped_notice_tests.rs"]
mod notices;
#[path = "diagnostics_unshipped_perf_tests.rs"]
mod perf;

const NOW: i64 = 100_000_000;
const OLD: i64 = NOW - GRACE_MS - 1_000;

#[test]
fn diagnostic_git_cost_fixture() {
    let fixture = Fixture::new("unshipped-git-cost");
    let repo = fixture.repo.to_str().unwrap();
    git(&fixture.repo, &["remote", "add", "origin", "."]);
    let base = git(&fixture.repo, &["rev-parse", "main"]);
    let tree = git(&fixture.repo, &["rev-parse", "campaign/lanes^{tree}"]);
    let conn = Connection::open(&fixture.db).unwrap();
    let mut deliveries = Vec::new();
    for index in 0..20 {
        let id = format!("wi_cost_{index}");
        fixture.seed(&id, None, OLD, true);
        let delivery = git(
            &fixture.repo,
            &["commit-tree", &tree, "-p", &base, "-m", &id],
        );
        conn.execute(
            "UPDATE work_items SET merged_ref=?2 WHERE id=?1",
            params![id, delivery],
        )
        .unwrap();
        fixture.dispatch_base(&id, &base);
        deliveries.push(delivery);
    }
    let mut merge_args = vec!["commit-tree", &tree, "-m", "integrated deliveries"];
    for delivery in &deliveries {
        merge_args.extend(["-p", delivery]);
    }
    let integrated = git(&fixture.repo, &merge_args);
    git(
        &fixture.repo,
        &["update-ref", "refs/heads/main", &integrated],
    );
    for index in 0..26 {
        let tip = git(
            &fixture.repo,
            &[
                "commit-tree",
                &tree,
                "-p",
                &integrated,
                "-m",
                &format!("pushed-{index}"),
            ],
        );
        git(
            &fixture.repo,
            &[
                "update-ref",
                &format!("refs/remotes/origin/pushed-{index}"),
                &tip,
            ],
        );
    }
    let counts = || {
        [
            "symbolic-ref",
            "show-ref",
            "check-ref-format",
            "remote",
            "for-each-ref",
            "merge-base",
            "rev-list",
            "cherry",
        ]
        .map(|command| worktree::git_command_count_for_test(repo, command))
    };
    let state = State::default();
    let graph_walks = || worktree::git_command_count_for_test(repo, "merge-base");
    let cold_start = graph_walks();
    fixture.refresh(&state, NOW);
    assert!(state.findings().is_empty());
    assert_eq!(graph_walks() - cold_start, deliveries.len() as u64);
    {
        let proofs = state.containment.lock().unwrap();
        assert_eq!(proofs.len(), deliveries.len());
        let witness = ("main".to_owned(), integrated.clone());
        assert!(proofs
            .values()
            .all(|proof| proof.witness.as_ref() == Some(&witness)));
    }
    let before = counts();
    fixture.refresh(&state, NOW);
    let after = counts();
    assert_eq!(after.iter().zip(before).map(|(a, b)| a - b).sum::<u64>(), 2);
    let advanced = git(
        &fixture.repo,
        &["commit-tree", &tree, "-p", &integrated, "-m", "push"],
    );
    git(&fixture.repo, &["update-ref", "refs/heads/main", &advanced]);
    // Replay the former whole-repository invalidation path on the same frozen tips.
    let branch = worktree::campaign_branch(repo, None).unwrap();
    worktree::configured_remotes(repo).unwrap();
    let branches = worktree::branch_tips(repo).unwrap();
    let refs: Vec<_> = branches
        .into_iter()
        .filter(|(name, _)| {
            name == &format!("refs/heads/{branch}") || name.starts_with("refs/remotes/")
        })
        .map(|(name, tip)| (name, tip.commit))
        .collect();
    for delivery in &deliveries {
        assert!(worktree::is_ancestor_of_any(repo, delivery, &refs).unwrap());
    }
    let moved = counts();
    assert_eq!(
        moved.iter().zip(after).map(|(a, b)| a - b).sum::<u64>(),
        deliveries.len() as u64 + 4
    );
    fixture.refresh(&state, NOW);
    let forwarded = counts();
    assert_eq!(
        forwarded.iter().zip(moved).map(|(a, b)| a - b).sum::<u64>(),
        3
    );
    let at = state.last_started.lock().unwrap().unwrap();
    for seconds in (30..=3600).step_by(30) {
        let at = at + Duration::from_secs(seconds);
        if state.refresh_due(at) {
            state
                .refresh_at(&fixture.store, NOW, &fixture.config, at)
                .unwrap();
        }
    }
    let hourly = counts();
    assert_eq!(
        hourly
            .iter()
            .zip(forwarded)
            .map(|(a, b)| a - b)
            .sum::<u64>(),
        24
    );
}

#[test]
fn shipping_is_not_judged_without_a_registered_projects_settings() {
    let fixture = Fixture::new("unshipped-no-project-view");
    fixture.config.bind_project(&fixture.repo, "repo");
    fixture.seed("wi_slice", None, OLD, true);
    let state = State::default();
    fixture.refresh(&state, NOW);
    assert!(state.findings().is_empty());

    fixture.release_branches(&[]);
    fixture.refresh(&state, NOW);
    assert_eq!(state.findings().len(), 1);
}

#[test]
fn unshipped_work_does_not_age_out_during_a_shutdown() {
    let fixture = Fixture::new("unshipped-after-shutdown");
    let settled = NOW;
    fixture.seed("wi_slice", None, settled, true);
    let awake = AwakeTime::load(&fixture.store);
    awake.note_pass(&fixture.store, settled + DAY_MS);
    let restarted = settled + 22 * DAY_MS;
    let state = State::default();
    fixture.refresh(&state, restarted);
    assert_eq!(state.findings().len(), 1);

    let later = restarted + 14 * DAY_MS;
    let clock = json!({"last_pass": later, "sleeps": [[settled + DAY_MS, restarted]]});
    fixture
        .store
        .save_module_config(
            prefrontal_core_store::change_feed::COMPUTER_SLEEPS_KEY,
            &clock.to_string(),
            later,
        )
        .unwrap();
    fixture.refresh(&state, later);
    assert!(state.findings().is_empty());
}

#[test]
fn cadence_keeps_the_completed_snapshot_until_due_or_requested() {
    let fixture = Fixture::new("unshipped-cadence");
    fixture.seed("wi_slice", None, OLD, true);
    let state = State::default();
    let at = Instant::now();
    assert!(state.refresh_due(at));
    state
        .refresh_at(&fixture.store, NOW, &fixture.config, at)
        .unwrap();
    let completed = state.findings();
    assert_eq!(completed.len(), 1);
    git(
        &fixture.repo,
        &["update-ref", "refs/heads/main", &fixture.merged_ref],
    );
    assert!(!state.refresh_due(at + REFRESH_INTERVAL - Duration::from_nanos(1)));
    assert_eq!(state.findings(), completed);
    assert!(state.refresh_due(at + REFRESH_INTERVAL));
    state.request_refresh();
    assert!(state.refresh_due(at + Duration::from_secs(30)));
    state
        .refresh_at(
            &fixture.store,
            NOW,
            &fixture.config,
            at + Duration::from_secs(30),
        )
        .unwrap();
    assert!(state.findings().is_empty());
    assert!(!state.refresh_due(at + Duration::from_secs(31)));
}

#[test]
fn fresh_settlement_does_not_request_refresh_before_the_periodic_deadline() {
    let fixture = Fixture::new("unshipped-settlement-wake");
    fixture.seed("wi_slice", None, NOW, true);
    let state = State::default();
    let at = Instant::now();
    assert!(state.refresh_due(at));
    state
        .refresh_at(&fixture.store, NOW, &fixture.config, at)
        .unwrap();
    assert!(!state.refresh_due(at));
    // Prepare an incomplete saga, then let a store writer publish its commit.
    Connection::open(&fixture.db)
        .unwrap()
        .execute(
            "UPDATE work_settlement_saga SET outcome='settling' WHERE item_id='wi_slice'",
            [],
        )
        .unwrap();
    assert!(fixture
        .store
        .fail_work_settlement(&format!("op-wi_slice-{NOW}"), "incomplete")
        .unwrap());
    assert!(!state.refresh_due(at + Duration::from_secs(1)));
    assert!(state.refresh_due(at + REFRESH_INTERVAL));
}

#[test]
fn negative_cache_checks_only_changed_or_added_refs() {
    let refs = vec![
        ("main".into(), "main-1".into()),
        ("release".into(), "release-1".into()),
    ];
    let initial = Containment::check(
        None,
        &refs,
        |_| Ok(false),
        |_, _| panic!("no positive proof"),
    )
    .unwrap();
    let changed = vec![refs[0].clone(), ("release".into(), "release-2".into())];
    let negative = Containment::check(
        Some(&initial),
        &changed,
        |tips| {
            assert_eq!(tips, &changed[1..]);
            Ok(false)
        },
        |_, _| panic!("negative proofs cannot fast-forward"),
    )
    .unwrap();
    let removed = Containment::check(
        Some(&negative),
        &changed[..1],
        |_| panic!("removal cannot ship a negative"),
        |_, _| panic!("no positive proof"),
    )
    .unwrap();
    let added = vec![changed[0].clone(), ("pushed".into(), "delivery".into())];
    let positive = Containment::check(
        Some(&removed),
        &added,
        |tips| {
            assert_eq!(tips, &added[1..]);
            Ok(true)
        },
        |_, _| panic!("no positive proof"),
    )
    .unwrap();
    assert_eq!(positive.witness, Some(added[1].clone()));
}

#[test]
fn a_default_probe_error_falls_back_to_the_full_search() {
    let refs = [
        ("main".into(), "main-tip".into()),
        ("release".into(), "release-tip".into()),
    ];
    let mut calls = Vec::new();
    let outcome = Containment::check(
        None,
        &refs,
        |tips| {
            calls.push(tips.to_vec());
            if calls.len() == 1 {
                return Err("default probe failed".into());
            }
            Ok(tips.contains(&refs[1]))
        },
        |_, _| panic!("no cached witness"),
    )
    .unwrap();
    assert_eq!(calls, [&refs[..1], &refs[..], &refs[..1]]);
    assert_eq!(outcome.witness, Some(refs[1].clone()));
}

#[test]
fn positive_cache_keeps_its_ref_across_fast_forwards_and_unrelated_rewrites() {
    let initial = Containment {
        refs: [
            ("main".into(), "main-1".into()),
            ("release".into(), "release-1".into()),
        ]
        .into(),
        witness: Some(("release".into(), "release-1".into())),
        landing: None,
    };
    let refs = vec![
        ("main".into(), "rewritten".into()),
        ("release".into(), "release-2".into()),
    ];
    let positive = Containment::check(
        Some(&initial),
        &refs,
        |_| panic!("do not rewalk a delivery"),
        |old, new| {
            assert_eq!((old, new), ("release-1", "release-2"));
            true
        },
    )
    .unwrap();
    assert_eq!(positive.witness, Some(refs[1].clone()));
    for current in [&refs[..1], &initial.refs[..]] {
        let negative = Containment::check(
            Some(&positive),
            current,
            |tips| {
                assert!(tips == current || tips == &current[..1]);
                Ok(false)
            },
            |_, _| false,
        )
        .unwrap();
        assert!(
            negative.witness.is_none(),
            "deletion and rewind invalidate the witness"
        );
    }
}

struct Fixture {
    store: Arc<AlfonsoCoreStore>,
    config: AppliedSettings,
    db: PathBuf,
    repo: PathBuf,
    merged_ref: String,
}

fn git(repo: &Path, args: &[&str]) -> String {
    git_at(repo, args, None)
}

fn git_at(repo: &Path, args: &[&str], date: Option<&str>) -> String {
    let mut command = std::process::Command::new("git");
    for key in [
        "GIT_AUTHOR_NAME",
        "GIT_AUTHOR_EMAIL",
        "GIT_COMMITTER_NAME",
        "GIT_COMMITTER_EMAIL",
        "GIT_CONFIG_COUNT",
        "GIT_CONFIG_PARAMETERS",
        "GIT_DIR",
        "GIT_WORK_TREE",
        "GIT_INDEX_FILE",
    ] {
        command.env_remove(key);
    }
    if let Some(date) = date {
        command.env("GIT_COMMITTER_DATE", date);
    }
    let output = command
        .args([
            "-c",
            "user.name=Diagnostics Test",
            "-c",
            "user.email=diagnostics@example.com",
        ])
        .args(args)
        .current_dir(repo)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).trim().to_owned()
}

impl Fixture {
    fn new(label: &str) -> Self {
        let dir = ScratchDir::new(label);
        let db = dir.join("store.db");
        let repo = dir.join("repo");
        std::fs::create_dir_all(&repo).unwrap();
        assert!(
            !repo.join(".git").exists(),
            "fixture must create its own repository"
        );
        git(&repo, &["init", "-q", "-b", "main"]);
        git(&repo, &["commit", "--allow-empty", "-qm", "base"]);
        git(&repo, &["switch", "-qc", "campaign/lanes"]);
        std::fs::write(repo.join("slice.txt"), "delivery\n").unwrap();
        git(&repo, &["add", "slice.txt"]);
        git(&repo, &["commit", "-qm", "slice"]);
        let merged_ref = git(&repo, &["rev-parse", "HEAD"]);
        let descriptor = dev_descriptor("diagnostics-unshipped-tests", db.to_string_lossy());
        let store = Arc::new(
            open_migrated_for_tests(&descriptor)
                .unwrap()
                .with_test_scratch(dir),
        );
        // These tests compare whole replies. On a loaded machine, opening the
        // store or reading it can add a slow_store_access finding. Disable
        // wall-clock measurement and discard any samples from opening the store.
        store.set_store_timing_enabled_for_test(false);
        Self {
            store,
            config: AppliedSettings::new(),
            db,
            repo,
            merged_ref,
        }
    }

    fn commit_file(&self, path: &str, contents: &str) -> String {
        std::fs::write(self.repo.join(path), contents).unwrap();
        git(&self.repo, &["add", path]);
        git(&self.repo, &["commit", "-qm", path]);
        git(&self.repo, &["rev-parse", "HEAD"])
    }

    fn dispatch_base(&self, id: &str, base: &str) {
        Connection::open(&self.db)
            .unwrap()
            .execute(
                "UPDATE work_settlement_saga SET execution_worktree_json=
                    json_set(execution_worktree_json, '$.baseSha', ?2) WHERE item_id=?1",
                params![id, base],
            )
            .unwrap();
    }

    fn patch_checks(&self) -> u64 {
        worktree::git_command_count_for_test(self.repo.to_str().unwrap(), "cherry")
    }

    fn release_branches(&self, branches: &[&str]) {
        use crate::core_config::applied::fixtures::view;
        self.config.bind_project(&self.repo, "repo");
        self.config.publish(view(
            None,
            Some(("repo", json!({"release_branches": branches}))),
        ));
    }

    fn refresh(&self, state: &State, now: i64) {
        state.refresh(&self.store, now, &self.config).unwrap();
    }

    fn campaign(&self, id: &str, branch: &str) {
        let conn = Connection::open(&self.db).unwrap();
        conn.execute(
            "INSERT INTO consult
                (consult_id, consult_kind, caller_kind, caller_directory,
                 prompt_json, resolved_scope_json, phase, created_at, updated_at,
                 caller_origin_dir, caller_project_id, caller_project_id_provisional,
                 caller_project_id_provisional_since)
             VALUES (?1, 'spec', 'diagnostics-test', ?2, '{}',
                  json_object('root', ?2), 'done', ?3, ?3, ?2, 'project_fixture', 0, NULL)",
            params![id, self.repo.to_string_lossy(), OLD],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO campaign (campaign_id, phase, created_at, updated_at, integration_ref)
             VALUES (?1, 'done', ?2, ?2, ?3)",
            params![id, OLD, branch],
        )
        .unwrap();
    }

    fn campaign_phase(&self, id: &str, phase: &str, outcome: Option<&str>) {
        let conn = Connection::open(&self.db).unwrap();
        conn.execute(
            "UPDATE consult SET phase=?2, terminal_reason=?3 WHERE consult_id=?1",
            params![id, phase, outcome],
        )
        .unwrap();
        conn.execute(
            "UPDATE campaign SET phase=?2, terminal_outcome=?3 WHERE campaign_id=?1",
            params![id, phase, outcome],
        )
        .unwrap();
    }

    fn seed(&self, id: &str, campaign: Option<&str>, settled_at: i64, integrated: bool) {
        let conn = Connection::open(&self.db).unwrap();
        self.seed_on(&conn, id, campaign, settled_at, integrated);
    }

    /// Seed many integrated items over one connection and in one transaction:
    /// a new connection reads the whole schema, and each commit waits for the disk.
    fn seed_many(&self, items: impl IntoIterator<Item = (String, i64)>) {
        let mut conn = Connection::open(&self.db).unwrap();
        let tx = conn.transaction().unwrap();
        for (id, settled_at) in items {
            self.seed_on(&tx, &id, None, settled_at, true);
        }
        tx.commit().unwrap();
    }

    fn seed_on(
        &self,
        conn: &Connection,
        id: &str,
        campaign: Option<&str>,
        settled_at: i64,
        integrated: bool,
    ) {
        conn.execute(
            "INSERT INTO work_items
                (id, type, title, status, created_at, updated_at, merged_ref, campaign_id)
             VALUES (?1, 'task', ?2, 'done', ?3, ?3, ?4, ?5)",
            params![
                id,
                format!("Title {id}"),
                settled_at,
                self.merged_ref,
                campaign
            ],
        )
        .unwrap();
        self.settlement(
            conn,
            id,
            settled_at,
            integrated,
            &self.repo.to_string_lossy(),
        );
    }

    fn seed_sweep(&self, count: usize) {
        // Many items share a timestamp, so the next pass has to use the id to
        // find where the last one stopped.
        self.seed_many(
            (0..count).map(|index| (format!("wi_sweep_{index:03}"), OLD + (index / 225) as i64)),
        );
        Connection::open(&self.db)
            .unwrap()
            .execute(
                "UPDATE work_items SET merged_ref=id WHERE id LIKE 'wi_sweep_%'",
                [],
            )
            .unwrap();
    }

    fn settlement(
        &self,
        conn: &Connection,
        id: &str,
        settled_at: i64,
        integrated: bool,
        repo: &str,
    ) {
        conn.execute(
            "INSERT INTO work_settlement_saga
                (operation_id, idempotency_key, item_id, expected_state_version, state_version,
                 phase, outcome, resolved_merged_ref, provenance_ref, affected_items_json,
                 created_at, updated_at, execution_worktree_json, integrated, accepted_ref)
             VALUES (?1, ?1, ?2, 1, 1, 'store_completed', 'settled', ?3, ?3,
                 json_array(?2), ?4, ?4, json_object('repoRoot', ?5), ?6, ?7)",
            params![
                format!("op-{id}-{settled_at}"),
                id,
                self.merged_ref,
                settled_at,
                repo,
                integrated,
                if integrated {
                    None
                } else {
                    Some(&self.merged_ref)
                }
            ],
        )
        .unwrap();
    }

    fn serve(&self, state: &State, window: i64) -> Value {
        let findings = state.findings();
        diagnostics_findings::reply(
            Inputs {
                store: &self.store,
                activity: &crate::session_activity::SessionActivityTracker::default(),
                report: &subc_client_rs::HealthReport::ok(),
                now: NOW,
                unshipped_settled_work: &findings,
            },
            json!({"window_ms": window}),
        )
        .unwrap()
    }
}

#[test]
fn a_settle_recorded_on_the_default_branch_whose_commit_left_it_asks_for_a_restamp() {
    // Settled with merged_ref "main" while the item's recorded commit sits only
    // on a side branch: "merge main into main" would be meaningless advice.
    let fixture = Fixture::new("unshipped-left-main");
    let conn = Connection::open(&fixture.db).unwrap();
    conn.execute(
        "INSERT INTO work_items (id, type, title, status, created_at, updated_at, merged_ref)
         VALUES ('wi_left', 'task', 'Title wi_left', 'done', ?1, ?1, ?2)",
        params![OLD, fixture.merged_ref],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO work_settlement_saga
            (operation_id, idempotency_key, item_id, expected_state_version, state_version,
             phase, outcome, resolved_merged_ref, provenance_ref, affected_items_json,
             created_at, updated_at, execution_worktree_json, integrated, accepted_ref)
         VALUES ('op-left', 'op-left', 'wi_left', 1, 1, 'store_completed', 'settled', 'main', ?1,
             json_array('wi_left'), ?2, ?2, json_object('repoRoot', ?3), 1, NULL)",
        params![fixture.merged_ref, OLD, fixture.repo.to_string_lossy()],
    )
    .unwrap();
    let state = State::default();
    fixture.refresh(&state, NOW);
    let reply = fixture.serve(&state, 1);
    let findings = reply["findings"].as_array().unwrap();
    assert_eq!(findings.len(), 1, "{reply}");
    assert_eq!(findings[0]["samples"][0]["holding_ref"], "main");
    assert_eq!(
        findings[0]["hint"],
        "the commits these items settled on are no longer on main: restamp each item to the commit that now carries its work, or settle it unintegrated if the work was dropped"
    );
}

#[test]
fn an_old_unmerged_settled_slice_is_reported_and_disappears_after_merging() {
    let fixture = Fixture::new("unshipped-merge");
    fixture.campaign("lanes", "campaign/lanes");
    fixture.seed("wi_slice", Some("lanes"), OLD, true);
    let state = State::default();
    fixture.refresh(&state, NOW);
    let reply = fixture.serve(&state, 1);
    let findings = reply["findings"].as_array().unwrap();
    assert_eq!(findings.len(), 1, "{reply}");
    let finding = &findings[0];
    assert_eq!(finding["check"], CHECK);
    assert_eq!(finding["severity"], "warn");
    assert_eq!(finding["count"], 0);
    assert_eq!(finding["first_seen_ms"], OLD);
    assert_eq!(finding["samples"][0]["work_item_id"], "wi_slice");
    assert_eq!(finding["samples"][0]["title"], "Title wi_slice");
    assert_eq!(finding["hint"], "merge campaign/lanes into main and deploy, or settle the items unintegrated if they were abandoned");
    assert!(finding.get("next").is_none());

    git(&fixture.repo, &["switch", "-q", "main"]);
    git(
        &fixture.repo,
        &["merge", "-q", "--no-ff", "-m", "ship", "campaign/lanes"],
    );
    fixture.refresh(&state, NOW + 1);
    assert_eq!(fixture.serve(&state, 1)["findings"], json!([]));
}

#[test]
fn open_campaign_slices_wait_until_their_integration_branch_ships() {
    let fixture = Fixture::new("unshipped-open-campaign");
    fixture.campaign("lanes", "campaign/lanes");
    fixture.campaign_phase("lanes", "dispatch", None);
    fixture.seed("wi_first", Some("lanes"), OLD, true);
    fixture.seed("wi_restamped", Some("lanes"), OLD + 1, false);
    let tip = fixture.commit_file("next.txt", "second slice\n");
    Connection::open(&fixture.db)
        .unwrap()
        .execute(
            "INSERT INTO work_stamp_correction (item_id, old_ref, new_ref, reason, restamped_at)
             VALUES ('wi_restamped', ?1, ?2, 'merged after all', ?3)",
            params![fixture.merged_ref, tip, OLD + 2],
        )
        .unwrap();

    let state = State::default();
    fixture.refresh(&state, NOW);
    let findings = state.findings();
    assert_eq!(findings.len(), 1, "{findings:?}");
    let finding = &findings[0];
    assert_eq!(finding["check"], WAITING);
    assert_eq!(finding["severity"], "info");
    assert_eq!(finding["count"], 2);
    assert_eq!(finding["campaign_ids"], json!(["lanes"]));
    assert_eq!(finding["integration_ref"], "campaign/lanes");
    assert_eq!(finding["first_seen_ms"], OLD);
    assert_eq!(finding["last_seen_ms"], OLD + 1);
    assert_eq!(finding["oldest_age_ms"], NOW - OLD);

    git(&fixture.repo, &["branch", "-f", "main", "campaign/lanes"]);
    fixture.refresh(&state, NOW + 1);
    assert!(state.findings().is_empty(), "main now contains both slices");
}

#[test]
fn closing_or_cancelling_a_campaign_starts_a_new_grace_period() {
    for (phase, outcome) in [("done", "completed"), ("failed", "canceled")] {
        let fixture = Fixture::new("unshipped-campaign-terminal");
        fixture.campaign("lanes", "campaign/lanes");
        fixture.seed("wi_slice", Some("lanes"), OLD, true);
        fixture.seed("wi_restamped", Some("lanes"), OLD + 1, false);
        let conn = Connection::open(&fixture.db).unwrap();
        conn.execute(
            "INSERT INTO work_stamp_correction (item_id, old_ref, new_ref, reason, restamped_at)
             VALUES ('wi_restamped', ?1, ?1, 'merged after all', ?2)",
            params![fixture.merged_ref, OLD + 2],
        )
        .unwrap();
        let state = State::default();
        fixture.campaign_phase("lanes", "dispatch", None);
        fixture.refresh(&state, NOW);
        assert_eq!(state.findings()[0]["check"], WAITING);

        let closed_at = NOW + 3 * DAY_MS;
        fixture.campaign_phase("lanes", phase, Some(outcome));
        if phase == "done" {
            conn.execute(
                "INSERT INTO work_items
                    (id, type, title, status, campaign_id, created_at, updated_at, completed_at)
                 VALUES ('wi_epic', 'epic', 'Made it', 'done', 'lanes', ?1, ?2, ?2)",
                params![OLD, closed_at],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO work_graph_mint
                    (campaign_id, revision, epic_id, payload_hash, payload_json, rigor,
                     verifier_inventory, created_at)
                 VALUES ('lanes', 0, 'wi_epic', 'hash', '{}', 'R1', 0, ?1)",
                [OLD],
            )
            .unwrap();
        } else {
            conn.execute(
                "INSERT INTO consult_terminal_tombstone
                    (consult_id, terminal_phase, terminal_reason, terminal_at, created_at)
                 VALUES ('lanes', ?1, ?2, ?3, ?3)",
                params![phase, outcome, closed_at],
            )
            .unwrap();
        }
        // A post-close update (such as `work integrate`) must not restart grace.
        conn.execute(
            "UPDATE campaign SET updated_at=?1 WHERE campaign_id='lanes'",
            [closed_at + 1_000],
        )
        .unwrap();
        for now in [closed_at + GRACE_MS - 1, closed_at + GRACE_MS] {
            fixture.refresh(&state, now);
            assert!(state.findings().is_empty(), "{phase}: still in grace");
        }
        for (now, severity, age_days) in [
            (closed_at + GRACE_MS + 1, "warn", 0),
            (closed_at + 3 * DAY_MS, "error", 3),
        ] {
            fixture.refresh(&state, now);
            let findings = state.findings();
            assert_eq!(findings.len(), 1, "{findings:?}");
            assert_eq!(findings[0]["check"], CHECK);
            assert_eq!(findings[0]["severity"], severity);
            assert_eq!(findings[0]["count"], age_days);
            assert_eq!(findings[0]["first_seen_ms"], OLD);
            assert_eq!(findings[0]["last_seen_ms"], OLD + 1);
        }
    }
}

#[test]
fn open_campaign_does_not_hide_an_off_branch_slice_or_standalone_work() {
    let fixture = Fixture::new("unshipped-off-campaign-branch");
    fixture.campaign("lanes", "campaign/lanes");
    fixture.campaign_phase("lanes", "dispatch", None);
    fixture.seed("wi_waiting", Some("lanes"), OLD, true);
    fixture.seed("wi_standalone", None, OLD, true);
    fixture.seed("wi_off_branch", Some("lanes"), OLD, true);
    git(&fixture.repo, &["switch", "-qc", "other", "main"]);
    let other = fixture.commit_file("other.txt", "not a slice\n");
    Connection::open(&fixture.db)
        .unwrap()
        .execute(
            "UPDATE work_items SET merged_ref=?1 WHERE id='wi_off_branch'",
            params![other],
        )
        .unwrap();

    let state = State::default();
    fixture.refresh(&state, NOW);
    let reply = fixture.serve(&state, 1);
    let findings = reply["findings"].as_array().unwrap();
    assert_eq!(findings.len(), 3, "{reply}");
    let warned: BTreeSet<_> = findings[..2]
        .iter()
        .map(|finding| {
            assert_eq!(finding["check"], CHECK);
            assert_eq!(finding["severity"], "warn");
            finding["samples"][0]["work_item_id"].as_str().unwrap()
        })
        .collect();
    assert_eq!(warned, BTreeSet::from(["wi_off_branch", "wi_standalone"]));
    assert_eq!(findings[2]["check"], WAITING);
    assert_eq!(findings[2]["count"], 1);
    assert_eq!(findings[2]["samples"][0]["work_item_id"], "wi_waiting");

    fixture.campaign_phase("lanes", "done", Some("completed"));
    Connection::open(&fixture.db)
        .unwrap()
        .execute(
            "UPDATE campaign SET updated_at=?1 WHERE campaign_id='lanes'",
            [NOW],
        )
        .unwrap();
    fixture.refresh(&state, NOW + 1);
    let findings = state.findings();
    assert_eq!(findings.len(), 2, "{findings:?}");
    assert_eq!(
        findings
            .iter()
            .map(|finding| {
                assert_eq!(finding["check"], CHECK);
                finding["samples"][0]["work_item_id"].as_str().unwrap()
            })
            .collect::<BTreeSet<_>>(),
        warned,
    );
}

#[test]
fn oldest_unshipped_settlement_ages_in_whole_days_and_errors_at_three_days() {
    let fixture = Fixture::new("unshipped-aging");
    fixture.seed("wi_oldest", None, NOW, true);
    fixture.seed("wi_newer", None, NOW + 1_000, true);
    let state = State::default();
    fixture.refresh(&state, NOW + GRACE_MS);
    assert!(state.findings().is_empty());

    let mut key = None;
    for (age, days, severity) in [
        (GRACE_MS + 1, 0, "warn"),
        (DAY_MS, 1, "warn"),
        (3 * DAY_MS - 1, 2, "warn"),
        (3 * DAY_MS, 3, "error"),
        (4 * DAY_MS, 4, "error"),
        (5 * DAY_MS, 5, "error"),
    ] {
        fixture.refresh(&state, NOW + age);
        let findings = state.findings();
        assert_eq!(findings.len(), 1);
        let finding = &findings[0];
        assert_eq!(finding["count"], days);
        assert_eq!(finding["severity"], severity);
        assert_eq!(finding["first_seen_ms"], NOW);
        assert_eq!(
            *key.get_or_insert_with(|| finding["key"].clone()),
            finding["key"]
        );
    }
}

#[test]
fn a_settled_commit_only_on_a_pushed_non_default_branch_is_shipped() {
    let fixture = Fixture::new("unshipped-pushed-deploy");
    fixture.seed("wi_deploy", None, OLD, true);
    let remote = fixture.repo.parent().unwrap().join("origin.git");
    git(
        &fixture.repo,
        &["init", "-q", "--bare", remote.to_str().unwrap()],
    );
    git(
        &fixture.repo,
        &["remote", "add", "origin", remote.to_str().unwrap()],
    );
    git(
        &fixture.repo,
        &[
            "push",
            "-q",
            "origin",
            "campaign/lanes:refs/heads/cleanup-oc1",
        ],
    );
    git(&fixture.repo, &["switch", "-q", "main"]);
    git(&fixture.repo, &["branch", "-D", "campaign/lanes"]);
    assert_eq!(
        git(
            &fixture.repo,
            &["branch", "-r", "--contains", &fixture.merged_ref]
        ),
        "origin/cleanup-oc1"
    );

    let state = State::default();
    fixture.refresh(&state, NOW);
    assert!(
        state.findings().is_empty(),
        "a pushed deploy branch ships the slice even while the default branch lags"
    );
}

#[test]
fn orphan_tracking_namespaces_ship_only_when_their_remote_is_configured() {
    let fixture = Fixture::new("unshipped-orphan-remotes");
    fixture.seed("wi_orphan", None, OLD, true);
    git(&fixture.repo, &["remote", "add", "origin", "."]);
    for branch in ["c3", "c4", "tmp"] {
        git(
            &fixture.repo,
            &[
                "update-ref",
                &format!("refs/remotes/w/{branch}"),
                &fixture.merged_ref,
            ],
        );
    }
    git(&fixture.repo, &["switch", "-q", "main"]);
    git(&fixture.repo, &["branch", "-D", "campaign/lanes"]);
    assert_eq!(git(&fixture.repo, &["remote"]), "origin");
    let state = State::default();
    fixture.refresh(&state, NOW);
    assert_eq!(
        state.findings().len(),
        1,
        "orphan w/* refs are not pushed branches"
    );

    git(&fixture.repo, &["remote", "add", "w", "."]);
    fixture.refresh(&state, NOW);
    assert!(
        state.findings().is_empty(),
        "any configured remote can ship work"
    );

    // Remove only the remote's configuration so the same tracking refs remain.
    git(&fixture.repo, &["config", "--remove-section", "remote.w"]);
    assert_eq!(git(&fixture.repo, &["remote"]), "origin");
    assert_eq!(
        git(
            &fixture.repo,
            &["for-each-ref", "--format=%(refname)", "refs/remotes/w/"]
        )
        .lines()
        .count(),
        3
    );
    fixture.refresh(&state, NOW);
    assert_eq!(
        state.findings().len(),
        1,
        "removing a remote expires shipped results"
    );
}

#[test]
fn orphan_default_and_release_upstreams_do_not_ship_work() {
    let fixture = Fixture::new("unshipped-orphan-upstreams");
    fixture.seed("wi_orphan", None, OLD, true);
    git(&fixture.repo, &["branch", "release/train", "main"]);
    fixture.release_branches(&["release/train"]);
    for branch in ["main", "release/train"] {
        git(
            &fixture.repo,
            &[
                "update-ref",
                &format!("refs/remotes/origin/{branch}"),
                &fixture.merged_ref,
            ],
        );
    }
    assert_eq!(git(&fixture.repo, &["remote"]), "");
    let state = State::default();
    fixture.refresh(&state, NOW);
    assert_eq!(
        state.findings().len(),
        1,
        "orphan origin upstreams cannot ship work"
    );
    git(&fixture.repo, &["remote", "add", "origin", "."]);
    fixture.refresh(&state, NOW);
    assert!(state.findings().is_empty());
}

#[test]
fn origin_branch_containment_is_batched_and_expires_when_refs_change() {
    let fixture = Fixture::new("unshipped-origin-snapshot");
    git(&fixture.repo, &["remote", "add", "origin", "."]);
    fixture.seed("wi_one", None, OLD, true);
    fixture.seed("wi_two", None, OLD + 1, true);
    let base = git(&fixture.repo, &["rev-parse", "main"]);
    fixture.dispatch_base("wi_one", &base);
    fixture.dispatch_base("wi_two", &base);
    for index in 0..24 {
        git(
            &fixture.repo,
            &[
                "update-ref",
                &format!("refs/remotes/origin/other-{index}"),
                &base,
            ],
        );
    }
    let repo = fixture.repo.to_str().unwrap();
    let state = State::default();
    for (tip, findings, walks) in [
        (Some(&base), 1, 1),
        (Some(&base), 1, 0),
        (Some(&fixture.merged_ref), 0, 1),
        (Some(&base), 1, 2),
        (None, 1, 0),
        (Some(&fixture.merged_ref), 0, 1),
    ] {
        match tip {
            Some(tip) => {
                git(
                    &fixture.repo,
                    &["update-ref", "refs/remotes/origin/cleanup-oc1", tip],
                );
            }
            None => {
                git(
                    &fixture.repo,
                    &["update-ref", "-d", "refs/remotes/origin/cleanup-oc1"],
                );
            }
        }
        let snapshots = worktree::git_command_count_for_test(repo, "for-each-ref");
        let graph_walks = worktree::git_command_count_for_test(repo, "merge-base");
        fixture.refresh(&state, NOW);
        assert_eq!(state.findings().len(), findings, "origin tip: {tip:?}");
        assert_eq!(
            worktree::git_command_count_for_test(repo, "for-each-ref") - snapshots,
            1
        );
        assert_eq!(
            worktree::git_command_count_for_test(repo, "merge-base") - graph_walks,
            walks
        );
    }
    assert_eq!(worktree::git_command_count_for_test(repo, "fetch"), 0);
}

#[test]
fn a_settled_commit_only_on_an_undeclared_local_branch_is_unshipped() {
    let fixture = Fixture::new("unshipped-local-only");
    fixture.seed("wi_local", None, OLD, true);
    git(&fixture.repo, &["branch", "-m", "cleanup-oc1"]);
    git(&fixture.repo, &["switch", "-q", "main"]);

    let state = State::default();
    fixture.refresh(&state, NOW);
    assert_eq!(state.findings().len(), 1);
    assert_eq!(
        state.findings()[0]["samples"][0]["work_item_id"],
        "wi_local"
    );
}

#[test]
fn standalone_items_of_one_repository_share_a_finding() {
    let mut fixture = Fixture::new("unshipped-standalone-group");
    let first = fixture.merged_ref.clone();
    fixture.seed("wi_first", None, OLD, true);
    fixture.merged_ref = fixture.commit_file("second.txt", "second\n");
    fixture.seed("wi_second", None, OLD - DAY_MS, true);
    git(&fixture.repo, &["switch", "-q", "main"]);

    let state = State::default();
    fixture.refresh(&state, NOW);
    let findings = state.findings();
    assert_eq!(findings.len(), 1, "{findings:?}");
    // Reported as days since the older item settled, so a newer item doesn't change it.
    assert_eq!(findings[0]["count"], 1);
    assert_eq!(findings[0]["samples"].as_array().unwrap().len(), 2);
    assert_eq!(findings[0]["samples"][0]["holding_ref"], first);
    let hint = findings[0]["hint"].as_str().unwrap();
    assert!(hint.contains("release_branches"), "{hint}");
}

#[test]
fn a_settled_commit_only_under_an_accepted_ref_is_unshipped() {
    let fixture = Fixture::new("unshipped-accepted-only");
    fixture.seed("wi_accepted", None, OLD, true);
    git(
        &fixture.repo,
        &[
            "update-ref",
            "refs/alfonso/accepted/task",
            &fixture.merged_ref,
        ],
    );
    git(&fixture.repo, &["switch", "-q", "main"]);
    git(&fixture.repo, &["branch", "-D", "campaign/lanes"]);
    assert_eq!(
        git(
            &fixture.repo,
            &[
                "for-each-ref",
                "--contains",
                &fixture.merged_ref,
                "--format=%(refname)"
            ]
        ),
        "refs/alfonso/accepted/task"
    );

    let state = State::default();
    fixture.refresh(&state, NOW);
    assert_eq!(state.findings().len(), 1);
    assert_eq!(
        state.findings()[0]["samples"][0]["work_item_id"],
        "wi_accepted"
    );
}

#[test]
fn a_settled_commit_on_master_is_shipped() {
    let fixture = Fixture::new("unshipped-master");
    fixture.seed("wi_master", None, OLD, true);
    git(&fixture.repo, &["branch", "-m", "main", "master"]);
    git(&fixture.repo, &["switch", "-q", "master"]);
    git(
        &fixture.repo,
        &["merge", "-q", "--ff-only", "campaign/lanes"],
    );
    git(&fixture.repo, &["branch", "-D", "campaign/lanes"]);

    let state = State::default();
    fixture.refresh(&state, NOW);
    assert!(state.findings().is_empty());
}

#[test]
fn a_settled_commit_on_fetched_origin_main_is_shipped_while_local_main_lags() {
    let mut fixture = Fixture::new("unshipped-fetched-origin");
    fixture.seed("wi_shipped", None, OLD, true);
    let remote = fixture.repo.parent().unwrap().join("origin.git");
    git(
        &fixture.repo,
        &["init", "-q", "--bare", remote.to_str().unwrap()],
    );
    git(
        &fixture.repo,
        &["remote", "add", "origin", remote.to_str().unwrap()],
    );
    git(
        &fixture.repo,
        &["push", "-q", "origin", "campaign/lanes:refs/heads/main"],
    );
    git(&fixture.repo, &["fetch", "-q", "origin"]);
    git(
        &fixture.repo,
        &["branch", "--set-upstream-to=origin/main", "main"],
    );
    assert_ne!(
        git(&fixture.repo, &["rev-parse", "main"]),
        fixture.merged_ref
    );
    assert_eq!(
        git(&fixture.repo, &["rev-parse", "refs/remotes/origin/main"]),
        fixture.merged_ref
    );

    let state = State::default();
    fixture.refresh(&state, NOW);
    assert!(
        state.findings().is_empty(),
        "the fetched upstream ships the slice even though local main still lags"
    );

    git(
        &fixture.repo,
        &["commit", "--allow-empty", "-qm", "not shipped"],
    );
    fixture.merged_ref = git(&fixture.repo, &["rev-parse", "HEAD"]);
    fixture.seed("wi_unshipped", None, OLD + 1, true);
    fixture.refresh(&state, NOW + 1);
    let findings = state.findings();
    assert_eq!(findings.len(), 1);
    assert_eq!(findings[0]["samples"].as_array().unwrap().len(), 1);
    assert_eq!(findings[0]["samples"][0]["work_item_id"], "wi_unshipped");
    assert_eq!(findings[0]["samples"][0]["default_branch"], "main");
    assert_eq!(
        findings[0]["samples"][0]["upstream_ref"],
        "refs/remotes/origin/main"
    );
    let summary = findings[0]["summary"].as_str().unwrap();
    assert!(summary.contains("has not reached main"), "{summary}");
    assert!(!summary.contains("refs/remotes/"), "{summary}");
    assert!(
        summary.contains(&format!(
            "wi_unshipped (\"Title wi_unshipped\", {})",
            fixture.merged_ref
        )),
        "{summary}"
    );
    assert_eq!(
        worktree::git_command_count_for_test(fixture.repo.to_str().unwrap(), "fetch"),
        0,
        "diagnosis must never fetch"
    );
}

#[test]
fn origin_fallback_containment_expires_when_either_tip_moves() {
    let fixture = Fixture::new("unshipped-upstream-cache");
    git(&fixture.repo, &["remote", "add", "origin", "."]);
    fixture.seed("wi_slice", None, OLD, true);
    let base = git(&fixture.repo, &["rev-parse", "main"]);
    let state = State::default();
    fixture.refresh(&state, NOW);
    assert_eq!(state.findings().len(), 1);

    for (local, upstream, count) in [
        (&base, &base, 1),
        (&base, &fixture.merged_ref, 0),
        (&base, &base, 1),
        (&fixture.merged_ref, &base, 0),
        (&base, &base, 1),
    ] {
        git(&fixture.repo, &["update-ref", "refs/heads/main", local]);
        git(
            &fixture.repo,
            &["update-ref", "refs/remotes/origin/main", upstream],
        );
        fixture.refresh(&state, NOW);
        assert_eq!(state.findings().len(), count, "tips: {local}, {upstream}");
    }
    git(
        &fixture.repo,
        &["update-ref", "-d", "refs/remotes/origin/main"],
    );
    fixture.refresh(&state, NOW);
    assert_eq!(state.findings().len(), 1);
    assert!(state.findings()[0]["samples"][0]
        .get("upstream_ref")
        .is_none());
}

#[test]
fn origin_main_ships_alongside_a_configured_upstream() {
    let fixture = Fixture::new("unshipped-configured-upstream");
    git(&fixture.repo, &["remote", "add", "origin", "."]);
    fixture.seed("wi_slice", None, OLD, true);
    let base = git(&fixture.repo, &["rev-parse", "main"]);
    git(&fixture.repo, &["remote", "add", "upstream", "."]);
    git(
        &fixture.repo,
        &["update-ref", "refs/remotes/upstream/trunk", &base],
    );
    git(
        &fixture.repo,
        &["branch", "--set-upstream-to=upstream/trunk", "main"],
    );
    git(
        &fixture.repo,
        &[
            "update-ref",
            "refs/remotes/origin/main",
            &fixture.merged_ref,
        ],
    );
    let state = State::default();
    fixture.refresh(&state, NOW);
    assert!(state.findings().is_empty());
    git(
        &fixture.repo,
        &["update-ref", "refs/remotes/origin/main", &base],
    );
    fixture.refresh(&state, NOW);
    assert_eq!(state.findings().len(), 1);
    assert_eq!(
        state.findings()[0]["samples"][0]["upstream_ref"],
        "refs/remotes/upstream/trunk"
    );
    git(
        &fixture.repo,
        &[
            "update-ref",
            "refs/remotes/upstream/trunk",
            &fixture.merged_ref,
        ],
    );
    fixture.refresh(&state, NOW);
    assert!(state.findings().is_empty());
}

#[test]
fn a_settled_commit_only_on_a_listed_release_branch_is_shipped() {
    let fixture = Fixture::new("unshipped-release-local");
    fixture.seed("wi_release", None, OLD, true);
    let base = git(&fixture.repo, &["rev-parse", "main"]);
    fixture.dispatch_base("wi_release", &base);
    git(&fixture.repo, &["branch", "release/train"]);
    fixture.release_branches(&["release/train"]);

    let state = State::default();
    fixture.refresh(&state, NOW);
    assert!(
        state.findings().is_empty(),
        "the listed release branch ships the slice while main still lags"
    );
    assert_ne!(base, fixture.merged_ref);
    assert_eq!(
        state
            .containment
            .lock()
            .unwrap()
            .values()
            .next()
            .unwrap()
            .witness,
        Some(("release/train".to_owned(), fixture.merged_ref))
    );
}

#[test]
fn a_release_branch_without_the_setting_does_not_hide_unshipped_work() {
    let fixture = Fixture::new("unshipped-release-absent");
    fixture.seed("wi_release", None, OLD, true);
    git(&fixture.repo, &["branch", "release/train"]);

    let state = State::default();
    fixture.refresh(&state, NOW);
    assert_eq!(state.findings().len(), 1);
    assert_eq!(
        state.findings()[0]["samples"][0]["work_item_id"],
        "wi_release"
    );
}

#[test]
fn release_branches_are_project_local_and_never_inherited_from_global_config() {
    let fixture = Fixture::new("unshipped-release-global");
    fixture.seed("wi_release", None, OLD, true);
    git(&fixture.repo, &["branch", "release/train"]);
    assert!(crate::core_config::parse_config_value(
        &json!({"release_branches": ["release/train"]})
    )
    .is_err());
    let state = State::default();
    fixture.refresh(&state, NOW);
    assert_eq!(state.findings().len(), 1);

    fixture.release_branches(&["release/train"]);
    fixture.refresh(&state, NOW);
    assert!(state.findings().is_empty());

    let other = Fixture::new("unshipped-release-other-project");
    other.seed("wi_other", None, OLD, true);
    git(&other.repo, &["branch", "release/train"]);
    state.refresh(&other.store, NOW, &fixture.config).unwrap();
    assert_eq!(
        state.findings().len(),
        1,
        "the other project's setting must not leak"
    );
}

#[test]
fn a_missing_listed_release_branch_is_ignored_and_logged_once_per_repository() {
    let fixture = Fixture::new("unshipped-release-missing");
    fixture.seed("wi_unshipped", None, OLD, true);
    fixture.release_branches(&["release/missing"]);
    // An orphan tracking ref must not make a missing local release branch a target.
    git(
        &fixture.repo,
        &[
            "update-ref",
            "refs/remotes/upstream/release/missing",
            &fixture.merged_ref,
        ],
    );

    let state = State::default();
    for _ in 0..2 {
        fixture.refresh(&state, NOW);
        let findings = state.findings();
        assert_eq!(findings.len(), 1);
        assert_eq!(findings[0]["samples"][0]["work_item_id"], "wi_unshipped");
        assert!(!findings[0]["summary"]
            .as_str()
            .unwrap()
            .contains("release/missing"));
    }
    let logged = state.missing_release_logged.lock().unwrap();
    assert_eq!(logged.len(), 1);
    assert!(logged.contains(fixture.repo.to_str().unwrap()));
}

#[test]
fn a_settled_commit_only_on_a_listed_release_branch_fetched_upstream_is_shipped() {
    let mut fixture = Fixture::new("unshipped-release-fetched");
    fixture.seed("wi_release", None, OLD, true);
    git(&fixture.repo, &["branch", "release/train", "main"]);
    fixture.release_branches(&["release/train"]);
    let remote = fixture.repo.parent().unwrap().join("origin.git");
    git(
        &fixture.repo,
        &["init", "-q", "--bare", remote.to_str().unwrap()],
    );
    git(
        &fixture.repo,
        &["remote", "add", "origin", remote.to_str().unwrap()],
    );
    git(
        &fixture.repo,
        &[
            "push",
            "-q",
            "origin",
            "campaign/lanes:refs/heads/release/train",
        ],
    );
    git(&fixture.repo, &["fetch", "-q", "origin"]);
    git(
        &fixture.repo,
        &[
            "branch",
            "--set-upstream-to=origin/release/train",
            "release/train",
        ],
    );

    let state = State::default();
    fixture.refresh(&state, NOW);
    assert!(
        state.findings().is_empty(),
        "the fetched release upstream ships the slice"
    );
    assert_ne!(
        git(&fixture.repo, &["rev-parse", "release/train"]),
        fixture.merged_ref
    );

    git(
        &fixture.repo,
        &["commit", "--allow-empty", "-qm", "not shipped"],
    );
    fixture.merged_ref = git(&fixture.repo, &["rev-parse", "HEAD"]);
    fixture.seed("wi_unshipped", None, OLD + 1, true);
    fixture.refresh(&state, NOW + 1);
    let findings = state.findings();
    assert_eq!(findings.len(), 1);
    assert_eq!(findings[0]["samples"].as_array().unwrap().len(), 1);
    assert_eq!(findings[0]["samples"][0]["work_item_id"], "wi_unshipped");
    let summary = findings[0]["summary"].as_str().unwrap();
    assert!(summary.contains("has not reached main"), "{summary}");
    assert!(!summary.contains("release/train"), "{summary}");
    assert_eq!(
        worktree::git_command_count_for_test(fixture.repo.to_str().unwrap(), "fetch"),
        0,
        "diagnosis must never fetch"
    );
}

#[test]
fn release_containment_expires_when_any_release_tip_moves_or_the_setting_changes() {
    let fixture = Fixture::new("unshipped-release-cache");
    git(&fixture.repo, &["remote", "add", "origin", "."]);
    fixture.seed("wi_release", None, OLD, true);
    let base = git(&fixture.repo, &["rev-parse", "main"]);
    git(&fixture.repo, &["branch", "release/train", &base]);
    git(&fixture.repo, &["branch", "release/other", &base]);
    fixture.release_branches(&["release/train", "release/other"]);
    let state = State::default();
    for (local, upstream, other, count) in [
        (&base, &base, &base, 1),
        (&fixture.merged_ref, &base, &base, 0),
        (&base, &base, &base, 1),
        (&base, &fixture.merged_ref, &base, 0),
        (&base, &base, &base, 1),
        (&base, &base, &fixture.merged_ref, 0),
        (&base, &base, &base, 1),
    ] {
        git(
            &fixture.repo,
            &["update-ref", "refs/heads/release/train", local],
        );
        git(
            &fixture.repo,
            &["update-ref", "refs/remotes/origin/release/train", upstream],
        );
        git(
            &fixture.repo,
            &["update-ref", "refs/heads/release/other", other],
        );
        fixture.refresh(&state, NOW);
        assert_eq!(
            state.findings().len(),
            count,
            "tips: {local}, {upstream}, {other}"
        );
    }
    fixture.release_branches(&["campaign/lanes"]);
    fixture.refresh(&state, NOW);
    assert!(state.findings().is_empty());
    fixture.release_branches(&[]);
    fixture.refresh(&state, NOW);
    assert_eq!(state.findings().len(), 1);
}

#[test]
fn an_unchanged_default_tip_reuses_containment_on_the_second_pass() {
    let fixture = Fixture::new("unshipped-cache");
    fixture.campaign("lanes", "campaign/lanes");
    fixture.seed("wi_one", Some("lanes"), OLD, true);
    fixture.seed("wi_two", Some("lanes"), OLD + 1, true);
    let state = State::default();
    let mut checks = 0;
    for _ in 0..2 {
        state
            .refresh_with(
                &fixture.store,
                NOW,
                |repo| {
                    let branch = worktree::campaign_branch(repo, None).unwrap();
                    Ok((
                        branch.clone(),
                        worktree::campaign_branch_tip(repo, &branch).unwrap(),
                        worktree::campaign_branch_upstream_tip(repo, &branch).unwrap(),
                    )
                        .into())
                },
                |repo, merged_ref, tips, _| {
                    checks += 1;
                    worktree::is_ancestor_of_any(repo, merged_ref, tips).map_err(|e| e.message)
                },
            )
            .unwrap();
        assert_eq!(state.findings()[0]["samples"].as_array().unwrap().len(), 2);
    }
    assert_eq!(
        checks, 1,
        "one git containment call for both items across both passes"
    );
}

#[test]
fn unintegrated_cancelled_and_recent_settlements_never_reach_git() {
    let fixture = Fixture::new("unshipped-exclusions");
    fixture.seed("wi_unintegrated", None, OLD, false);
    fixture.seed("wi_cancelled", None, OLD, true);
    fixture.seed("wi_recent", None, NOW - GRACE_MS, true);
    fixture.seed("wi_superseded", None, OLD, true);
    let conn = Connection::open(&fixture.db).unwrap();
    conn.execute(
        "UPDATE work_items SET status='cancelled' WHERE id='wi_cancelled'",
        [],
    )
    .unwrap();
    fixture.settlement(
        &conn,
        "wi_superseded",
        OLD + 1,
        false,
        &fixture.repo.to_string_lossy(),
    );
    let state = State::default();
    state
        .refresh_with(
            &fixture.store,
            NOW,
            |_| panic!("excluded items must not resolve a repository"),
            |_, _, _, _| panic!("excluded items must not run git containment"),
        )
        .unwrap();
    assert_eq!(state.findings(), Vec::<Value>::new());
}

#[test]
fn an_unintegrated_settle_corrected_to_an_unshipped_ref_is_checked() {
    let fixture = Fixture::new("unshipped-corrected-unintegrated");
    fixture.seed("wi_corrected", None, OLD, false);
    let state = State::default();
    fixture.refresh(&state, NOW);
    assert!(state.findings().is_empty());

    git(
        &fixture.repo,
        &["switch", "-qc", "incorrect-anchor", "main"],
    );
    let corrected = fixture.commit_file("other.txt", "not the delivered slice\n");
    assert!(!worktree::ref_contains_commit(
        fixture.repo.to_str().unwrap(),
        &fixture.merged_ref,
        &corrected,
    ));
    // Seed a bad historical correction directly. Live restamp would refuse this
    // ref, but diagnostics must still inspect integration claims already stored.
    let conn = Connection::open(&fixture.db).unwrap();
    conn.execute(
        "INSERT INTO work_stamp_correction (item_id,old_ref,new_ref,reason,restamped_at)
         VALUES ('wi_corrected',?1,?2,'incorrect integration claim',?3)",
        params![fixture.merged_ref, corrected, NOW],
    )
    .unwrap();
    let rows = fixture
        .store
        .diagnostics_settled_work(OLD - 1, NOW, 201, None)
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].merged_ref, corrected,
        "the corrected ref, not the receipt, is checked"
    );
    fixture.refresh(&state, NOW + 1);
    let findings = state.findings();
    assert_eq!(
        findings.len(),
        1,
        "an immutable unintegrated receipt must not hide a later merged claim"
    );
    assert_eq!(findings[0]["samples"][0]["work_item_id"], "wi_corrected");
    assert_eq!(findings[0]["samples"][0]["merged_ref"], corrected);
    let integrated: bool = conn
        .query_row(
            "SELECT integrated FROM work_settlement_saga WHERE item_id='wi_corrected'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!(!integrated, "the original settlement remains unintegrated");

    conn.execute(
        "INSERT INTO work_stamp_correction (item_id,old_ref,new_ref,reason,restamped_at)
         VALUES ('wi_corrected',?1,NULL,'withdraw integration claim',?2)",
        params![corrected, NOW + 2],
    )
    .unwrap();
    fixture.refresh(&state, NOW + 3);
    assert!(
        state.findings().is_empty(),
        "the latest correction decides eligibility"
    );
}

/// A project may land deliveries as cherry-picks merged through a pull request: the
/// settlement resolved the delivery commit, which never reaches main, and a
/// later stamp recorded the merge that did. The stamped ref is the one checked.
#[test]
fn a_stamped_merged_ref_on_main_wins_over_the_settlement_commit() {
    let fixture = Fixture::new("unshipped-stamped");
    fixture.seed("wi_cherry", None, OLD, true);
    git(&fixture.repo, &["switch", "-q", "main"]);
    git(
        &fixture.repo,
        &["commit", "--allow-empty", "-qm", "cherry-picked copy"],
    );
    let landed = git(&fixture.repo, &["rev-parse", "HEAD"]);
    let state = State::default();
    fixture.refresh(&state, NOW);
    assert_eq!(
        state.findings().len(),
        1,
        "the delivery commit is not on main"
    );
    Connection::open(&fixture.db)
        .unwrap()
        .execute(
            "UPDATE work_items SET merged_ref=?1 WHERE id='wi_cherry'",
            [&landed],
        )
        .unwrap();
    fixture.refresh(&state, NOW + 1);
    assert!(state.findings().is_empty(), "{:?}", state.findings());
}

#[test]
fn standalone_work_uses_its_recorded_ref_and_the_campaign_default_branch_resolver() {
    let fixture = Fixture::new("unshipped-default");
    fixture.seed("wi_standalone", None, OLD, true);
    let state = State::default();
    assert_eq!(
        fixture.serve(&state, 1)["findings"],
        json!([]),
        "queries do not initiate the scan"
    );
    fixture.refresh(&state, NOW);
    assert_eq!(
        state.findings()[0]["samples"][0]["holding_ref"],
        fixture.merged_ref
    );
    git(&fixture.repo, &["branch", "trunk"]);
    git(
        &fixture.repo,
        &[
            "symbolic-ref",
            "refs/remotes/origin/HEAD",
            "refs/remotes/origin/trunk",
        ],
    );
    fixture.refresh(&state, NOW + 1);
    assert!(
        state.findings().is_empty(),
        "origin/HEAD selects trunk even though main still lacks the slice"
    );
}

#[test]
fn groups_keep_counts_oldest_time_and_five_samples_per_repository_and_ref() {
    let fixture = Fixture::new("unshipped-groups");
    fixture.campaign("lanes", "campaign/lanes");
    fixture.campaign("other", "campaign/other");
    fixture.seed("wi_0", Some("lanes"), OLD - DAY_MS, true);
    for index in 1..6 {
        fixture.seed(&format!("wi_{index}"), Some("lanes"), OLD + index, true);
    }
    fixture.seed("wi_other", Some("other"), OLD, true);
    fixture.seed("wi_other_repo", Some("lanes"), OLD, true);
    Connection::open(&fixture.db).unwrap().execute(
        "UPDATE work_settlement_saga SET execution_worktree_json=?1 WHERE item_id='wi_other_repo'",
        [json!({"repoRoot": "/repos/other"}).to_string()],
    ).unwrap();
    let state = State::default();
    state
        .refresh_with(
            &fixture.store,
            NOW,
            |_| Ok(("main".into(), "tip".into(), None).into()),
            |_, _, _, _| Ok(false),
        )
        .unwrap();
    let findings = state.findings();
    assert_eq!(findings.len(), 3);
    let group = findings
        .iter()
        .find(|finding| finding["samples"][0]["work_item_id"] == "wi_5")
        .unwrap();
    assert_eq!(group["count"], 1);
    let summary = group["summary"].as_str().unwrap();
    assert!(summary.starts_with("6 settled work items in "));
    let items = (1..=5)
        .rev()
        .map(|index| format!("wi_{index} (\"Title wi_{index}\", {})", fixture.merged_ref))
        .collect::<Vec<_>>()
        .join(", ");
    assert!(
        summary.ends_with(&format!(". Items: {items} and 1 more.")),
        "{summary}"
    );
    assert_eq!(group["first_seen_ms"], OLD - DAY_MS);
    assert_eq!(group["last_seen_ms"], OLD + 5);
    assert_eq!(group["samples"].as_array().unwrap().len(), 5);
    assert_eq!(group["samples"][0]["work_item_id"], "wi_5");
    assert!(group["samples"]
        .as_array()
        .unwrap()
        .iter()
        .all(|sample| sample["work_item_id"] != "wi_0"));
    assert_ne!(findings[0]["key"], findings[1]["key"]);
    // The query must keep the completed snapshot even if the repository goes away.
    std::fs::remove_dir_all(&fixture.repo).unwrap();
    assert_eq!(
        fixture.serve(&state, 1)["findings"]
            .as_array()
            .unwrap()
            .len(),
        3
    );
}

#[test]
fn a_slow_boot_sample_does_not_add_a_finding_after_timing_is_disabled() {
    let fixture = Fixture::new("unshipped-slow-boot");
    let state = State::default();
    // Recreate a timing sample recorded before the fixture disables measurement.
    fixture.store.set_store_timing_enabled_for_test(true);
    fixture
        .store
        .set_controlled_store_read_timing_for_test("boot.migrate", Duration::from_secs(2));
    let reply = prefrontal_core::write_ledger::with_store_label("boot.migrate", || {
        fixture.serve(&state, 1)
    });
    assert_eq!(reply["findings"][0]["check"], "slow_store_access");
    assert_eq!(reply["findings"][0]["samples"][0]["label"], "boot.migrate");

    fixture.store.set_store_timing_enabled_for_test(false);
    assert_eq!(fixture.serve(&state, 1)["findings"], json!([]));

    fixture.store.set_store_timing_enabled_for_test(true);
    assert_eq!(fixture.serve(&state, 1)["findings"], json!([]));
}

#[test]
fn a_slow_store_read_does_not_add_a_finding_to_the_compared_replies() {
    // Hold one store read past the one-second slow-access warning, as a loaded
    // machine can, instead of relying on real load.
    const HELD_MS: u64 = 1_100;
    let fixture = Fixture::new("unshipped-slow-read");
    fixture.seed("wi_standalone", None, OLD, true);
    let state = State::default();
    state
        .refresh_with(
            &fixture.store,
            NOW,
            |_| Ok(("main".into(), "tip".into(), None).into()),
            |_, _, _, _| Ok(false),
        )
        .unwrap();
    assert_eq!(state.findings().len(), 1);
    let slow = |reply: &Value| {
        reply["findings"]
            .as_array()
            .unwrap()
            .iter()
            .any(|finding| finding["check"] == "slow_store_access")
    };

    let started = Instant::now();
    fixture.store.set_next_store_read_delay_for_test(HELD_MS);
    let reply = fixture.serve(&state, 1);
    assert!(started.elapsed() >= Duration::from_millis(HELD_MS));
    assert_eq!(reply["findings"], json!(state.findings()), "{reply}");

    // With the measurement on, the same held read becomes its own finding:
    // the extra entry the fixture keeps out of every other test's reply.
    fixture.store.set_store_timing_enabled_for_test(true);
    fixture.store.set_next_store_read_delay_for_test(HELD_MS);
    let reply = fixture.serve(&state, 1);
    assert!(slow(&reply), "{reply}");
}

#[test]
fn first_sweep_limit_clears_when_all_items_shipped() {
    let fixture = Fixture::new("unshipped-cap");
    fixture.seed_many((0..=PASS_LIMIT).map(|index| (format!("wi_{index:03}"), OLD + index as i64)));
    let state = State::default();
    state
        .refresh_with(
            &fixture.store,
            NOW,
            |_| Ok(("main".into(), "tip".into(), None).into()),
            |_, _, _, _| Ok(true),
        )
        .unwrap();
    let findings = state.findings();
    assert_eq!(findings.len(), 1);
    assert_eq!(findings[0]["key"], "scan_limit");
    assert!(findings[0]["summary"].as_str().unwrap().contains(CUT));
    state
        .refresh_with(
            &fixture.store,
            NOW,
            |_| Ok(("main".into(), "tip".into(), None).into()),
            |_, _, _, _| Ok(true),
        )
        .unwrap();
    assert!(state.findings().is_empty());
}

#[test]
fn oldest_unshipped_of_450_settlements_is_found_in_three_bounded_passes() {
    let fixture = Fixture::new("unshipped-full-sweep");
    fixture.seed_sweep(450);
    let state = State::default();
    let mut examined = HashSet::new();
    for (pass, expected_checks) in [(1, 200), (2, 400), (3, 450), (4, 450)] {
        let mut checks = 0;
        state
            .refresh_with(
                &fixture.store,
                NOW,
                |_| Ok(("main".into(), "tip".into(), None).into()),
                |_, merged_ref, _, _| {
                    checks += 1;
                    assert!(examined.insert(merged_ref.to_owned()), "duplicate walk");
                    Ok(merged_ref != "wi_sweep_025")
                },
            )
            .unwrap();
        assert!(checks <= PASS_LIMIT);
        assert_eq!(examined.len(), expected_checks, "pass {pass}");
        let findings = state.findings();
        if pass < 3 {
            assert_eq!(findings.len(), 1);
            assert_eq!(findings[0]["key"], "scan_limit");
        } else {
            assert_eq!(findings.len(), 1);
            assert_eq!(findings[0]["samples"].as_array().unwrap().len(), 1);
            assert_eq!(findings[0]["samples"][0]["work_item_id"], "wi_sweep_025");
            assert!(!findings[0]["summary"].as_str().unwrap().contains(CUT));
        }
    }
}

#[test]
fn findings_aggregate_current_results_from_every_page() {
    let fixture = Fixture::new("unshipped-sweep-aggregation");
    fixture.seed_sweep(450);
    let state = State::default();
    for expected_samples in [1, 1, 2, 2] {
        state
            .refresh_with(
                &fixture.store,
                NOW,
                |_| Ok(("main".into(), "tip".into(), None).into()),
                |_, merged_ref, _, _| Ok(!matches!(merged_ref, "wi_sweep_025" | "wi_sweep_430")),
            )
            .unwrap();
        let findings = state.findings();
        assert_eq!(findings.len(), 1);
        assert_eq!(
            findings[0]["samples"].as_array().unwrap().len(),
            expected_samples
        );
        assert!(findings[0]["samples"]
            .as_array()
            .unwrap()
            .iter()
            .any(|sample| { sample["work_item_id"] == "wi_sweep_430" }));
    }
}

#[test]
fn shipping_tip_changes_expire_all_pages_and_recheck_on_the_next_sweep() {
    let fixture = Fixture::new("unshipped-sweep-tips");
    fixture.seed_sweep(450);
    let state = State::default();
    for (tip, upstream, shipped) in [
        ("main-1", "origin-1", false),
        ("main-2", "origin-2", true),
        ("main-3", "origin-3", false),
    ] {
        let mut examined = HashSet::new();
        for pass in 1..=3 {
            let mut checks = 0;
            state
                .refresh_with(
                    &fixture.store,
                    NOW,
                    |_| {
                        Ok((
                            "main".into(),
                            tip.into(),
                            Some(("refs/remotes/origin/main".into(), upstream.into())),
                        )
                            .into())
                    },
                    |_, merged_ref, _, _| {
                        // Locating a positive witness may probe subsets of these refs.
                        if examined.insert(merged_ref.to_owned()) {
                            checks += 1;
                        }
                        Ok(shipped || merged_ref != "wi_sweep_025")
                    },
                )
                .unwrap();
            assert!(checks <= PASS_LIMIT);
            let findings = state.findings();
            if pass < 3 {
                assert!(findings.iter().all(|finding| {
                    finding["samples"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .all(|sample| sample["work_item_id"] != "wi_sweep_025")
                }));
            } else if shipped {
                assert!(findings.is_empty());
            } else {
                assert_eq!(findings.len(), 1);
                assert_eq!(findings[0]["samples"][0]["work_item_id"], "wi_sweep_025");
            }
            if tip != "main-1" {
                assert!(findings
                    .iter()
                    .all(|finding| finding["key"] != "scan_limit"));
            }
        }
        assert_eq!(examined.len(), 450);
    }
}

#[test]
fn recent_unshipped_work_is_not_hidden_by_250_older_shipped_items() {
    let fixture = Fixture::new("unshipped-recent-window");
    let day = 24 * 60 * 60 * 1_000;
    let now = 30 * day;
    fixture.seed_many((0..250).map(|index| (format!("wi_history_{index:03}"), now - 7 * day)));
    let shipped_ref = git(&fixture.repo, &["rev-parse", "main"]);
    Connection::open(&fixture.db).unwrap().execute(
        "UPDATE work_settlement_saga SET resolved_merged_ref=?1 WHERE item_id LIKE 'wi_history_%'",
        [shipped_ref],
    ).unwrap();
    fixture.seed(
        "wi_recent_unshipped",
        None,
        now - 13 * 60 * 60 * 1_000,
        true,
    );
    let state = State::default();
    fixture.refresh(&state, now);
    let findings = state.findings();
    let finding = findings
        .iter()
        .find(|finding| {
            finding["samples"]
                .as_array()
                .unwrap()
                .iter()
                .any(|sample| sample["work_item_id"] == "wi_recent_unshipped")
        })
        .expect(
            "recent unshipped work must survive the 200-item cap ahead of older shipped history",
        );
    assert!(finding["summary"].as_str().unwrap().contains(CUT));
}

#[test]
fn twenty_day_old_settlements_are_not_examined() {
    let fixture = Fixture::new("unshipped-outside-window");
    let day = 24 * 60 * 60 * 1_000;
    let now = 30 * day;
    fixture.seed("wi_twenty_days_old", None, now - 20 * day, true);
    let state = State::default();
    state
        .refresh_with(
            &fixture.store,
            now,
            |_| panic!("a settlement outside the 14-day window must not resolve a repository"),
            |_, _, _, _| {
                panic!("a settlement outside the 14-day window must not run git containment")
            },
        )
        .unwrap();
    assert!(state.findings().is_empty());
}

fn vector_fixture(label: &str) -> Fixture {
    let fixture = Fixture::new(label);
    fixture.campaign("lanes", "campaign/sidekick-lanes");
    fixture.seed("wi_lanes_one", Some("lanes"), OLD, true);
    fixture.seed("wi_lanes_two", Some("lanes"), OLD + 100, true);
    let conn = Connection::open(&fixture.db).unwrap();
    conn.execute(
        "UPDATE work_settlement_saga SET execution_worktree_json=?1, resolved_merged_ref=?2",
        params![
            json!({"repoRoot": "/repos/example"}).to_string(),
            "1111111111111111111111111111111111111111"
        ],
    )
    .unwrap();
    // The item's own merged_ref wins over the settlement's when set, so pin it too.
    conn.execute(
        "UPDATE work_items SET merged_ref=?1",
        params!["1111111111111111111111111111111111111111"],
    )
    .unwrap();
    fixture
}

fn check_vector(fixture: &Fixture, state: &State, filename: &str) {
    let reply = fixture.serve(state, diagnostics_findings::DEFAULT_WINDOW_MS);
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/diagnostics-findings-v1")
        .join(filename);
    let mut bytes = serde_json::to_vec_pretty(&json!({"result": reply})).unwrap();
    bytes.push(b'\n');
    if std::env::var_os("UPDATE_DIAGNOSTICS_FINDINGS_VECTORS").is_some() {
        std::fs::write(&path, &bytes).unwrap();
    }
    assert_eq!(bytes, std::fs::read(path).unwrap());
}

#[test]
fn diagnostics_findings_v1_vectors_match_serving_replies() {
    let fixture = vector_fixture("unshipped-vector");
    let state = State::default();
    state
        .refresh_with(
            &fixture.store,
            NOW,
            |_| Ok(("main".into(), "default-tip".into(), None).into()),
            |_, _, _, _| Ok(false),
        )
        .unwrap();
    check_vector(&fixture, &state, "reply-unshipped-settled-work.json");
}

#[test]
fn diagnostics_findings_v1_waiting_vector_matches_serving_reply() {
    let fixture = vector_fixture("waiting-vector");
    fixture.campaign_phase("lanes", "dispatch", None);
    let branch = "campaign/sidekick-lanes";
    let reference = "refs/heads/campaign/sidekick-lanes";
    let state = State::default();
    state
        .refresh_with(
            &fixture.store,
            NOW,
            |_| {
                let mut shipping = ShippingTips::from(("main".into(), "default-tip".into(), None));
                shipping
                    .local_branches
                    .insert(branch.into(), (reference.into(), "campaign-tip".into()));
                Ok(shipping)
            },
            |_, _, tips, _| Ok(tips.iter().any(|(name, _)| name == reference)),
        )
        .unwrap();
    check_vector(&fixture, &state, "reply-waiting-on-campaign-branch.json");
}

#[test]
fn a_delivery_squashed_on_its_own_is_shipped() {
    let mut fixture = Fixture::new("unshipped-squash-single");
    let base = git(&fixture.repo, &["rev-parse", "main"]);
    fixture.merged_ref = fixture.commit_file("second.txt", "second\n");
    fixture.seed("wi_single", None, OLD, true);
    fixture.dispatch_base("wi_single", &base);

    let state = State::default();
    fixture.refresh(&state, NOW);
    assert_eq!(state.findings().len(), 1);

    git(&fixture.repo, &["switch", "-q", "main"]);
    fixture.commit_file("unrelated.txt", "main advanced\n");
    git(&fixture.repo, &["merge", "--squash", &fixture.merged_ref]);
    git(&fixture.repo, &["commit", "-qm", "squash delivery"]);
    let squash = git(&fixture.repo, &["rev-parse", "HEAD"]);
    let later = fixture.commit_file("later.txt", "not part of the squash\n");

    fixture.refresh(&state, NOW + 1);
    assert!(state.findings().is_empty(), "{:?}", state.findings());
    let witness = || {
        state
            .containment
            .lock()
            .unwrap()
            .values()
            .next()
            .unwrap()
            .landing
            .clone()
            .map(|proof| match proof {
                LandingProof::Squash(sha) => sha,
                other => panic!("expected squash proof, got {other:?}"),
            })
    };
    assert_eq!(witness().as_deref(), Some(squash.as_str()));

    // The local branch can lag while its fetched upstream carries the squash.
    let patch_batches =
        || worktree::git_command_count_for_test(fixture.repo.to_str().unwrap(), "patch-id");
    let batches = patch_batches();
    assert!(batches > 0);
    git(&fixture.repo, &["remote", "add", "origin", "."]);
    git(
        &fixture.repo,
        &["update-ref", "refs/remotes/origin/main", &later],
    );
    git(&fixture.repo, &["reset", "--hard", &base]);
    fixture.refresh(&state, NOW + 2);
    assert_eq!(witness().as_deref(), Some(squash.as_str()));
    assert!(state.findings().is_empty());
    assert_eq!(
        patch_batches(),
        batches,
        "ref moves reuse immutable patch IDs"
    );

    git(
        &fixture.repo,
        &["update-ref", "-d", "refs/remotes/origin/main"],
    );
    fixture.refresh(&state, NOW + 3);
    assert_eq!(witness(), None);
    assert_eq!(state.findings().len(), 1);

    // A squash reachable only through a second parent doesn't prove landing.
    git(
        &fixture.repo,
        &[
            "merge",
            "-s",
            "ours",
            "--no-ff",
            "-m",
            "keep main's tree",
            &later,
        ],
    );
    fixture.refresh(&state, NOW + 4);
    assert_eq!(witness(), None);
    assert_eq!(state.findings().len(), 1);
}

#[test]
fn two_deliveries_squashed_together_are_still_unshipped() {
    let mut fixture = Fixture::new("unshipped-squash-together");
    let base = git(&fixture.repo, &["rev-parse", "main"]);
    let second_base = fixture.merged_ref.clone();
    fixture.seed("wi_first", None, OLD, true);
    fixture.dispatch_base("wi_first", &base);
    fixture.merged_ref = fixture.commit_file("second.txt", "second\n");
    fixture.seed("wi_second", None, OLD, true);
    fixture.dispatch_base("wi_second", &second_base);

    git(&fixture.repo, &["switch", "-q", "main"]);
    git(&fixture.repo, &["merge", "--squash", &fixture.merged_ref]);
    git(&fixture.repo, &["commit", "-qm", "squash both deliveries"]);

    let state = State::default();
    fixture.refresh(&state, NOW);
    assert_eq!(
        worktree::git_command_count_for_test(fixture.repo.to_str().unwrap(), "patch-id"),
        1,
        "both dispatch ranges and the shipping commits share one patch-ID batch"
    );
    let findings = state.findings();
    assert_eq!(findings.len(), 1, "both items settled on bare commits");
    let samples: BTreeSet<_> = findings
        .iter()
        .flat_map(|finding| finding["samples"].as_array().unwrap())
        .map(|sample| sample["work_item_id"].as_str().unwrap())
        .collect();
    assert_eq!(samples, BTreeSet::from(["wi_first", "wi_second"]));
}

fn subject_landing_fixture(label: &str, branch_only: bool) -> (Fixture, String, String) {
    let mut fixture = Fixture::new(label);
    let base = fixture.merged_ref.clone();
    let first = fixture.commit_file("first.txt", "the delivery patch\n");
    fixture.merged_ref = fixture.commit_file("second.txt", "the other delivery patch\n");
    if branch_only {
        git(
            &fixture.repo,
            &["commit", "--amend", "-qm", "second.txt (branch-only)"],
        );
        fixture.merged_ref = git(&fixture.repo, &["rev-parse", "HEAD"]);
    }
    fixture.seed("wi_subject", None, OLD, true);
    fixture.dispatch_base("wi_subject", &base);
    git(&fixture.repo, &["switch", "-q", "main"]);
    git(&fixture.repo, &["merge", "--ff-only", &base]);
    git(&fixture.repo, &["switch", "-qc", "land/delivery"]);
    git(&fixture.repo, &["cherry-pick", "--no-commit", &first]);
    std::fs::create_dir(fixture.repo.join("moved")).unwrap();
    git(&fixture.repo, &["mv", "first.txt", "moved/first.txt"]);
    std::fs::write(
        fixture.repo.join("moved/first.txt"),
        "edited while landing\n",
    )
    .unwrap();
    git(&fixture.repo, &["add", "moved/first.txt"]);
    git(&fixture.repo, &["commit", "-qC", &first]);
    let landed = git(&fixture.repo, &["rev-parse", "HEAD"]);
    assert_ne!(landed, first);
    (fixture, base, landed)
}

fn merge_subject_landing(fixture: &Fixture) {
    git(&fixture.repo, &["switch", "-q", "main"]);
    git(
        &fixture.repo,
        &[
            "merge",
            "--no-ff",
            "-qm",
            "merge the landing branch",
            "land/delivery",
        ],
    );
}

#[test]
fn deliveries_of_one_repository_share_its_list_of_branches() {
    let mut fixture = Fixture::new("unshipped-shared-refs");
    fixture.seed("wi_first", None, OLD, true);
    fixture.merged_ref = fixture.commit_file("second.txt", "second\n");
    fixture.seed("wi_second", None, OLD, true);

    let state = State::default();
    let check = || {
        let cache = state.containment.lock().unwrap();
        let lists: Vec<_> = cache.values().map(|outcome| &outcome.refs).collect();
        assert_eq!(lists.len(), 2);
        assert!(Arc::ptr_eq(lists[0], lists[1]));
    };
    fixture.refresh(&state, NOW);
    check();
    git(&fixture.repo, &["switch", "-q", "main"]);
    fixture.commit_file("main.txt", "main moved\n");
    fixture.refresh(&state, NOW + 1);
    check();
}

#[test]
fn a_subject_landing_on_a_merged_branch_ships_edited_commits() {
    let (fixture, base, first) = subject_landing_fixture("unshipped-subject-merge", false);
    git(&fixture.repo, &["cherry-pick", &fixture.merged_ref]);
    let second = git(&fixture.repo, &["rev-parse", "HEAD"]);
    merge_subject_landing(&fixture);

    let state = State::default();
    fixture.refresh(&state, NOW);
    assert!(state.findings().is_empty(), "{:?}", state.findings());
    let expected = BTreeSet::from([first.as_str(), second.as_str()]);
    let check_witnesses = || {
        let outcomes = state.containment.lock().unwrap();
        let proof = outcomes.values().next().unwrap().landing.as_ref().unwrap();
        assert_eq!(proof.kind(), "subject");
        assert_eq!(
            proof
                .witnesses()
                .iter()
                .map(String::as_str)
                .collect::<BTreeSet<_>>(),
            expected
        );
    };
    check_witnesses();

    let git_count =
        |command| worktree::git_command_count_for_test(fixture.repo.to_str().unwrap(), command);
    let histories = git_count("log");
    let ancestry = git_count("rev-list");
    assert_eq!(ancestry, 1, "both witnesses share one ancestry walk");
    fixture.refresh(&state, NOW + 1);
    check_witnesses();
    assert_eq!(git_count("log"), histories);
    assert_eq!(git_count("rev-list"), ancestry);

    git(&fixture.repo, &["remote", "add", "origin", "."]);
    git(
        &fixture.repo,
        &["update-ref", "refs/remotes/origin/main", "HEAD"],
    );
    git(&fixture.repo, &["reset", "--hard", &base]);
    fixture.refresh(&state, NOW + 2);
    check_witnesses();
    assert!(state.findings().is_empty());
    assert_eq!(
        git_count("rev-list"),
        ancestry,
        "fetched upstream reuses ancestry decisions"
    );

    git(
        &fixture.repo,
        &["update-ref", "-d", "refs/remotes/origin/main"],
    );
    fixture.refresh(&state, NOW + 3);
    assert_eq!(
        state.findings()[0]["samples"][0]["work_item_id"],
        "wi_subject"
    );
}

#[test]
fn a_subject_landing_does_not_ship_if_a_regular_commit_is_missing() {
    let (fixture, _, _) = subject_landing_fixture("unshipped-subject-missing", false);
    merge_subject_landing(&fixture);

    let state = State::default();
    fixture.refresh(&state, NOW);
    assert_eq!(
        state.findings()[0]["samples"][0]["work_item_id"],
        "wi_subject"
    );
}

#[test]
fn a_subject_landing_does_not_ship_if_the_author_email_differs() {
    let (fixture, _, _) = subject_landing_fixture("unshipped-subject-author", true);
    git(
        &fixture.repo,
        &[
            "commit",
            "--amend",
            "--no-edit",
            "--author=Diagnostics Test <different@example.com>",
        ],
    );
    merge_subject_landing(&fixture);

    let state = State::default();
    fixture.refresh(&state, NOW);
    assert_eq!(
        state.findings()[0]["samples"][0]["work_item_id"],
        "wi_subject"
    );
}

#[test]
fn a_subject_landing_can_drop_a_branch_only_commit() {
    let (fixture, _, landed) = subject_landing_fixture("unshipped-subject-branch-only", true);
    merge_subject_landing(&fixture);

    let state = State::default();
    fixture.refresh(&state, NOW);
    assert!(state.findings().is_empty(), "{:?}", state.findings());
    assert_eq!(
        state
            .containment
            .lock()
            .unwrap()
            .values()
            .next()
            .unwrap()
            .landing,
        Some(LandingProof::Subject(vec![landed]))
    );
}

#[test]
fn a_subject_landing_does_not_ship_if_the_paths_are_unrelated() {
    let (fixture, _, _) = subject_landing_fixture("unshipped-subject-path", true);
    git(
        &fixture.repo,
        &["mv", "moved/first.txt", "moved/unrelated.txt"],
    );
    git(&fixture.repo, &["commit", "--amend", "--no-edit"]);
    merge_subject_landing(&fixture);

    let state = State::default();
    fixture.refresh(&state, NOW);
    assert_eq!(
        state.findings()[0]["samples"][0]["work_item_id"],
        "wi_subject"
    );
}

#[test]
fn a_subject_landing_does_not_count_a_commit_older_than_the_dispatch_base() {
    let (fixture, _, _) = subject_landing_fixture("unshipped-subject-cutoff", true);
    git_at(
        &fixture.repo,
        &["commit", "--amend", "--no-edit"],
        Some("2001-02-03T04:05:06Z"),
    );
    merge_subject_landing(&fixture);

    let state = State::default();
    fixture.refresh(&state, NOW);
    assert_eq!(
        state.findings()[0]["samples"][0]["work_item_id"],
        "wi_subject"
    );
}

#[test]
fn a_subject_landing_does_not_count_an_ancestor_of_the_dispatch_base() {
    let (fixture, _, _) = subject_landing_fixture("unshipped-subject-ancestor", true);
    git_at(
        &fixture.repo,
        &["commit", "--allow-empty", "-qm", "clock went backwards"],
        Some("2001-02-03T04:05:06Z"),
    );
    let skewed_base = git(&fixture.repo, &["rev-parse", "HEAD"]);
    fixture.seed("wi_skewed_base", None, OLD + 1, true);
    fixture.dispatch_base("wi_skewed_base", &skewed_base);
    merge_subject_landing(&fixture);

    let state = State::default();
    fixture.refresh(&state, NOW);
    let findings = state.findings();
    assert_eq!(findings.len(), 1);
    assert_eq!(findings[0]["samples"].as_array().unwrap().len(), 1);
    assert_eq!(findings[0]["samples"][0]["work_item_id"], "wi_skewed_base");
}

#[test]
fn a_cherry_picked_stack_uses_the_recorded_dispatch_base() {
    let mut fixture = Fixture::new("unshipped-cherry-stack");
    // The fixture's slice.txt commit is outside this delivery and never reaches main.
    let base = fixture.merged_ref.clone();
    let first = fixture.commit_file("first.txt", "first\n");
    let second = fixture.commit_file("second.txt", "second\n");
    fixture.merged_ref = second.clone();
    fixture.seed("wi_stack", None, OLD, true);
    fixture.dispatch_base("wi_stack", &base);
    git(&fixture.repo, &["switch", "-q", "main"]);
    fixture.commit_file("main.txt", "main diverged\n");
    git(&fixture.repo, &["cherry-pick", &first, &second]);
    assert_ne!(git(&fixture.repo, &["rev-parse", "HEAD"]), second);

    let state = State::default();
    fixture.refresh(&state, NOW);
    assert!(state.findings().is_empty());
    assert_eq!(fixture.patch_checks(), 1);

    // A corrected base changes the range even when the commit and tips stay put.
    let original_base = git(&fixture.repo, &["rev-parse", &format!("{base}^")]);
    fixture.dispatch_base("wi_stack", &original_base);
    fixture.refresh(&state, NOW + 1);
    assert_eq!(state.findings().len(), 1);
    assert_eq!(
        fixture.patch_checks(),
        1,
        "the older patch is absent from main"
    );
}

#[test]
fn a_merge_delivery_is_shipped_when_its_side_commits_are_cherry_picked() {
    let mut fixture = Fixture::new("unshipped-cherry-merge");
    let first = fixture.merged_ref.clone();
    let second = fixture.commit_file("second.txt", "second\n");
    git(&fixture.repo, &["switch", "-q", "main"]);
    let base = fixture.commit_file("main.txt", "main diverged\n");
    git(&fixture.repo, &["switch", "-qc", "delivery"]);
    git(
        &fixture.repo,
        &[
            "merge",
            "-q",
            "--no-ff",
            "-m",
            "delivery merge",
            "campaign/lanes",
        ],
    );
    fixture.merged_ref = git(&fixture.repo, &["rev-parse", "HEAD"]);
    fixture.seed("wi_merge", None, OLD, true);
    fixture.dispatch_base("wi_merge", &base);
    git(&fixture.repo, &["switch", "-q", "main"]);
    git(&fixture.repo, &["cherry-pick", &first, &second]);

    let state = State::default();
    fixture.refresh(&state, NOW);
    assert!(state.findings().is_empty());
    assert_eq!(fixture.patch_checks(), 1);
}

#[test]
fn an_unshipped_delivery_is_named_apart_from_the_refs_checked_for_it() {
    let mut fixture = Fixture::new("unshipped-receipt-attribution");
    let delivery = "wi_delivery";
    let review = "wi_review";
    let open = "wi_open";
    let base = git(&fixture.repo, &["rev-parse", "main"]);
    for index in 2..=5 {
        fixture.merged_ref = fixture.commit_file(&format!("slice-{index}.txt"), "delivery\n");
    }
    fixture.seed(delivery, None, OLD, true);
    fixture.dispatch_base(delivery, &base);
    fixture.seed(review, None, OLD + 1, true);
    fixture.dispatch_base(review, &fixture.merged_ref);
    Connection::open(&fixture.db)
        .unwrap()
        .execute_batch(
            "UPDATE work_items SET merged_ref=NULL;
             INSERT INTO work_items (id, type, title, status, created_at, updated_at)
               VALUES ('wi_open', 'task', 'Open callgraph task', 'open', 0, 0);",
        )
        .unwrap();
    git(&fixture.repo, &["switch", "-q", "main"]);
    let open_tip = fixture.commit_file("callgraph.txt", "separate task\n");
    git(&fixture.repo, &["reset", "--hard", &base]);
    git(&fixture.repo, &["remote", "add", "origin", "."]);
    let remote_main = "refs/remotes/origin/main";
    let remote_open = "refs/remotes/origin/alfonso/task/callgraph";
    git(&fixture.repo, &["update-ref", remote_main, &base]);
    git(&fixture.repo, &["update-ref", remote_open, &open_tip]);

    let state = State::default();
    fixture.refresh(&state, NOW);
    let findings = state.findings();
    assert_eq!(findings.len(), 1);
    let finding = &findings[0];
    let samples = finding["samples"].as_array().unwrap();
    assert_eq!(samples.len(), 1, "the review delivered no commits");
    assert_eq!(samples[0]["work_item_id"], delivery);
    assert_eq!(samples[0]["title"], "Title wi_delivery");
    assert_eq!(samples[0]["merged_ref"], fixture.merged_ref);
    assert_eq!(samples[0]["holding_ref"], fixture.merged_ref);
    let summary = finding["summary"].as_str().unwrap();
    assert!(summary.contains("Title wi_delivery"), "{summary}");
    assert!(!summary.contains(review), "{summary}");
    assert!(!summary.contains(open), "{summary}");
    assert!(!summary.contains(remote_open), "{summary}");
    assert_eq!(
        finding["checked_refs"],
        json!(["main", remote_main, remote_open])
    );

    let checks_before_landing = fixture.patch_checks();
    git(&fixture.repo, &["switch", "-qc", "upstream-main"]);
    fixture.commit_file("upstream.txt", "unrelated upstream change\n");
    git(
        &fixture.repo,
        &["cherry-pick", &format!("{base}..{}", fixture.merged_ref)],
    );
    git(&fixture.repo, &["update-ref", remote_main, "HEAD"]);
    assert!(!worktree::is_ancestor(
        fixture.repo.to_str().unwrap(),
        &fixture.merged_ref,
        remote_main
    )
    .unwrap());
    let equivalent: Vec<_> = git(
        &fixture.repo,
        &["cherry", remote_main, &fixture.merged_ref, &base],
    )
    .lines()
    .map(str::to_owned)
    .collect();
    assert_eq!(equivalent.len(), 5);
    assert!(equivalent.iter().all(|commit| commit.starts_with("- ")));
    fixture.refresh(&state, NOW + 1);
    assert!(state.findings().is_empty(), "{:?}", state.findings());
    assert!(fixture.patch_checks() > checks_before_landing);
    let cache = state.containment.lock().unwrap();
    assert_eq!(cache.len(), 1, "the review must not reach Git");
    let outcome = cache.values().next().unwrap();
    assert_eq!(
        outcome.witness.as_ref().map(|(name, _)| name.as_str()),
        Some(remote_main)
    );
    assert!(outcome.landing.is_none(), "exact patches were sufficient");
}

#[test]
fn a_review_settled_on_its_cherry_picked_dispatch_base_has_nothing_to_ship() {
    let mut fixture = Fixture::new("unshipped-review-at-base");
    let first = fixture.merged_ref.clone();
    let second = fixture.commit_file("second.txt", "second\n");
    fixture.merged_ref = second.clone();
    fixture.seed("wi_review", None, OLD, true);
    fixture.dispatch_base("wi_review", &second);

    git(&fixture.repo, &["switch", "-q", "main"]);
    let base = fixture.commit_file("main.txt", "main diverged\n");
    git(&fixture.repo, &["switch", "-qc", "delivery"]);
    git(
        &fixture.repo,
        &[
            "merge",
            "-q",
            "--no-ff",
            "-m",
            "delivery merge",
            "campaign/lanes",
        ],
    );
    fixture.merged_ref = git(&fixture.repo, &["rev-parse", "HEAD"]);
    git(&fixture.repo, &["switch", "-q", "main"]);
    git(&fixture.repo, &["cherry-pick", &first, &second]);
    assert_eq!(
        git(&fixture.repo, &["cherry", "main", "campaign/lanes"]),
        format!("- {first}\n- {second}")
    );

    let state = State::default();
    fixture.refresh(&state, NOW);
    assert!(state.findings().is_empty(), "{:?}", state.findings());
    assert_eq!(
        worktree::git_command_count_for_test(fixture.repo.to_str().unwrap(), "remote"),
        0,
        "no-op settlements should not initiate repository discovery"
    );

    fixture.seed("wi_delivery", None, OLD, true);
    fixture.dispatch_base("wi_delivery", &base);
    fixture.refresh(&state, NOW + 1);
    assert!(state.findings().is_empty(), "{:?}", state.findings());
    assert_eq!(
        fixture.patch_checks(),
        1,
        "the merge has two delivery patches"
    );
    fixture.refresh(&state, NOW + 2);
    assert_eq!(fixture.patch_checks(), 1, "reuse the merge's proof");
}

#[test]
fn a_partly_cherry_picked_stack_is_still_unshipped() {
    let mut fixture = Fixture::new("unshipped-cherry-partial");
    let first = fixture.merged_ref.clone();
    fixture.merged_ref = fixture.commit_file("second.txt", "second\n");
    fixture.seed("wi_partial", None, OLD, true);
    git(&fixture.repo, &["switch", "-q", "main"]);
    fixture.commit_file("main.txt", "main diverged\n");
    git(&fixture.repo, &["cherry-pick", &first]);

    let state = State::default();
    fixture.refresh(&state, NOW);
    assert_eq!(
        fixture.patch_checks(),
        1,
        "partial delivery must be patch-checked"
    );
    let findings = state.findings();
    assert_eq!(findings.len(), 1);
    assert_eq!(findings[0]["samples"][0]["work_item_id"], "wi_partial");
}

#[test]
fn ordinary_ancestry_ships_without_a_patch_check() {
    let fixture = Fixture::new("unshipped-cherry-ancestry");
    fixture.seed("wi_ancestor", None, OLD, true);
    git(&fixture.repo, &["switch", "-q", "main"]);
    git(
        &fixture.repo,
        &["merge", "-q", "--ff-only", "campaign/lanes"],
    );

    let state = State::default();
    fixture.refresh(&state, NOW);
    assert!(state.findings().is_empty());
    assert_eq!(fixture.patch_checks(), 0);
}

#[test]
fn a_cherry_picked_stack_without_a_recorded_base_uses_the_merge_base() {
    let mut fixture = Fixture::new("unshipped-cherry-legacy");
    let first = fixture.merged_ref.clone();
    fixture.merged_ref = fixture.commit_file("second.txt", "second\n");
    fixture.seed("wi_legacy", None, OLD, true);
    git(&fixture.repo, &["switch", "-q", "main"]);
    fixture.commit_file("main.txt", "main diverged\n");
    git(&fixture.repo, &["cherry-pick", &first, &fixture.merged_ref]);

    let state = State::default();
    fixture.refresh(&state, NOW);
    assert!(state.findings().is_empty());
    assert_eq!(fixture.patch_checks(), 1);
}

#[test]
fn patches_split_across_shipping_refs_do_not_ship_a_delivery() {
    let fixture = Fixture::new("unshipped-cherry-split");
    let base = git(&fixture.repo, &["rev-parse", "main"]);
    let first = fixture.merged_ref.clone();
    let second = fixture.commit_file("second.txt", "second\n");
    git(&fixture.repo, &["switch", "-q", "main"]);
    git(&fixture.repo, &["switch", "-qc", "release"]);
    fixture.commit_file("release.txt", "release diverged\n");
    git(&fixture.repo, &["cherry-pick", &second]);
    let release = git(&fixture.repo, &["rev-parse", "HEAD"]);
    git(&fixture.repo, &["switch", "-q", "main"]);
    fixture.commit_file("main.txt", "main diverged\n");
    git(&fixture.repo, &["cherry-pick", &first]);
    let main = git(&fixture.repo, &["rev-parse", "HEAD"]);

    assert!(!worktree::is_patch_equivalent_to_any(
        fixture.repo.to_str().unwrap(),
        &second,
        Some(&base),
        &[("main".into(), main), ("release".into(), release)],
    )
    .unwrap());
}

#[test]
fn an_empty_non_merge_range_cannot_prove_patch_equivalence() {
    let fixture = Fixture::new("unshipped-cherry-empty");
    let main = git(&fixture.repo, &["rev-parse", "main"]);
    assert!(!worktree::is_patch_equivalent_to_any(
        fixture.repo.to_str().unwrap(),
        &fixture.merged_ref,
        Some(&fixture.merged_ref),
        &[("main".into(), main)],
    )
    .unwrap());
    assert_eq!(fixture.patch_checks(), 0);
}

#[test]
fn patch_equivalence_reuses_frozen_pairs_when_shipping_refs_change() {
    let fixture = Fixture::new("unshipped-frozen-pairs");
    let repo = fixture.repo.to_str().unwrap();
    let base = git(&fixture.repo, &["rev-parse", "main"]);
    let compare = |delivery: &str, base: Option<&str>, tip: &str| {
        worktree::is_patch_equivalent_to_any(
            repo,
            delivery,
            base,
            &[("shipping".into(), tip.into())],
        )
        .unwrap()
    };
    assert!(!compare(&fixture.merged_ref, Some(&base), &base));
    assert_eq!(fixture.patch_checks(), 1);
    let cold = worktree::git_command_count_for_test(repo, "rev-list");
    assert!(!worktree::is_patch_equivalent_to_any(
        repo,
        &fixture.merged_ref,
        Some(&base),
        &[
            ("renamed".into(), base.clone()),
            ("alias".into(), base.clone())
        ],
    )
    .unwrap());
    assert_eq!(fixture.patch_checks(), 1);
    assert_eq!(worktree::git_command_count_for_test(repo, "rev-list"), cold);

    git(&fixture.repo, &["switch", "-q", "main"]);
    fixture.commit_file("diverged.txt", "diverged\n");
    git(&fixture.repo, &["cherry-pick", &fixture.merged_ref]);
    let shipped = git(&fixture.repo, &["rev-parse", "HEAD"]);
    assert!(compare(&fixture.merged_ref, Some(&base), "HEAD"));
    assert_eq!(fixture.patch_checks(), 2);
    assert!(compare(&fixture.merged_ref, Some(&base), &shipped));
    assert_eq!(fixture.patch_checks(), 2);
    git(&fixture.repo, &["reset", "--hard", &base]);
    assert!(!compare(&fixture.merged_ref, Some(&base), "HEAD"));
    assert_eq!(fixture.patch_checks(), 2);

    assert!(!compare(
        &fixture.merged_ref,
        Some(&fixture.merged_ref),
        &shipped
    ));
    assert_eq!(fixture.patch_checks(), 2, "an empty range proves nothing");
    assert!(!compare(&fixture.merged_ref, None, &base));
    assert_eq!(
        fixture.patch_checks(),
        3,
        "an inferred base is a different key"
    );
    assert!(compare(&shipped, Some(&base), &shipped));
    assert_eq!(
        fixture.patch_checks(),
        4,
        "a different delivery is a new pair"
    );
}

#[test]
fn patch_equivalence_does_not_cache_missing_object_errors() {
    let fixture = Fixture::new("unshipped-frozen-errors");
    let repo = fixture.repo.to_str().unwrap();
    let base = git(&fixture.repo, &["rev-parse", "main"]);
    let tips = vec![("main".into(), "a".repeat(40))];
    for _ in 0..2 {
        assert!(worktree::is_patch_equivalent_to_any(
            repo,
            &fixture.merged_ref,
            Some(&base),
            &tips,
        )
        .is_err());
    }
    assert_eq!(fixture.patch_checks(), 2);
}

#[test]
fn a_patch_check_error_is_unknown_and_is_retried() {
    let mut fixture = Fixture::new("unshipped-cherry-error");
    let first = fixture.merged_ref.clone();
    let base = git(&fixture.repo, &["rev-parse", "main"]);
    fixture.merged_ref = fixture.commit_file("second.txt", "second\n");
    fixture.seed("wi_error", None, OLD, true);
    fixture.dispatch_base("wi_error", "missing-base");
    git(&fixture.repo, &["switch", "-q", "main"]);
    fixture.commit_file("main.txt", "main diverged\n");
    git(&fixture.repo, &["cherry-pick", &first]);

    let state = State::default();
    fixture.refresh(&state, NOW);
    assert!(
        state.findings().is_empty(),
        "unknown work must not be warned about"
    );
    assert!(
        state.containment.lock().unwrap().is_empty(),
        "errors must not cache shipped"
    );
    fixture.dispatch_base("wi_error", &base);
    fixture.refresh(&state, NOW + 1);
    assert_eq!(state.findings().len(), 1);
    assert_eq!(
        fixture.patch_checks(),
        0,
        "the remaining patch is absent from main"
    );
}
