use serde_json::json;

use super::*;
use crate::{dev_descriptor, open_migrated_for_tests, ScratchDir};

const HEAD: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const WORKER: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const QUICK: &str = "cccccccccccccccccccccccccccccccc";

fn store() -> (ScratchDir, AlfonsoCoreStore) {
    let scratch = ScratchDir::new("session-description");
    let path = scratch.path().join("core.db");
    let store = open_migrated_for_tests(&dev_descriptor(
        prefrontal_core::MODULE_ID,
        path.to_str().unwrap(),
    ))
    .unwrap();
    store
        .with_conn(|conn| {
            conn.execute_batch(&format!(
                "INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,agent_id,bound_session,created_at,updated_at)
                   VALUES('{HEAD}','head',3,'opencode2','agent_one','opencode2:ses_head',1,1);
                 INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,sidekick_session,bound_session,parent_ref,worker_runner,created_at,updated_at)
                   VALUES('{WORKER}','worker',1,'broca','sidekick-one','sidekick-one','{HEAD}','broca',1,1);
                 INSERT INTO quick_session_names(id,session) VALUES('qs_one','ses_quick');
                 INSERT INTO quick_sessions(id,session,project_id,folder,persona,persona_version,persona_incarnation,
                     persona_revision_json,persona_templates_json,model_provider,model_id,runner,harness,scope,created_at_ms,open_request_key)
                   VALUES('qs_one','ses_quick','project-one','/garden','@example/persona-chat','1.2.0','one','{{}}','{{}}',
                          'provider','model','broca','broca','{QUICK}',1,'open-one');"
            ))
        })
        .unwrap();
    (scratch, store)
}

fn plan(byte: char) -> String {
    byte.to_string().repeat(64)
}

fn description(plan_id: &str, contract: &str) -> PlanDescription {
    PlanDescription {
        plan_id: plan_id.into(),
        agent_id: Some("agent_one".into()),
        project_id: None,
        role_contract: Some(contract.into()),
        role_package: None,
        role_package_version: None,
        read_only: true,
        step_transforms: json!([]),
    }
}

fn record(store: &AlfonsoCoreStore, scope: &str, epoch: u64, plan_id: &str, now: i64) {
    store
        .record_session_description(scope, epoch, &description(plan_id, "one"), now)
        .unwrap();
}

fn kept(store: &AlfonsoCoreStore, scope: &str) -> Vec<String> {
    store
        .with_read(|conn| {
            conn.prepare("SELECT plan_id FROM session_description WHERE scope_ref=?1 ORDER BY 1")?
                .query_map([scope], |row| row.get(0))?
                .collect()
        })
        .unwrap()
}

fn newest(store: &AlfonsoCoreStore, scope: &str) -> Option<String> {
    store
        .with_read(|conn| {
            conn.query_row(
                "SELECT plan_id FROM session_description WHERE scope_ref=?1 AND replaced_at_ms IS NULL",
                [scope],
                |row| row.get(0),
            )
            .optional()
        })
        .unwrap()
}

fn end(store: &AlfonsoCoreStore, scope: &str, at: Option<i64>) {
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE session_scope SET removed_at=?2 WHERE scope_ref=?1",
                params![scope, at],
            )
        })
        .unwrap();
}

#[test]
fn a_ref_finds_its_live_session_and_a_run_the_session_that_started_it() {
    let (_scratch, store) = store();
    let head = store.described_scope(HEAD, 10).unwrap().unwrap();
    assert_eq!((head.epoch, head.run_id), (3, None));
    assert_eq!(head.session.session.as_deref(), Some("ses_head"));
    // No runner is bound to this session, and its harness has several.
    assert_eq!(head.session.runner, None);
    let quick = store.described_scope(QUICK, 10).unwrap().unwrap();
    assert_eq!(quick.session.kind, SessionScopeKind::Head);
    assert_eq!(
        quick.session.subject,
        DescribedSubject::Quick {
            persona: "@example/persona-chat".into(),
            version: "1.2.0".into()
        }
    );

    store
        .insert_owned_run_scope(&crate::run_scope::NewOwnedRunScope {
            run_id: "run-one".into(),
            outer_call_key: None,
            owner: crate::run_scope::RunScopeOwner::Head("agent_one".into()),
            invoking_ref: WORKER.into(),
            invoking_epoch: 1,
            expires_at_ms: 100,
            catalog_json: "[]".into(),
        })
        .unwrap();
    let run = store.described_scope("run:run-one", 10).unwrap().unwrap();
    assert_eq!((run.epoch, run.run_id.as_deref()), (1, Some("run-one")));
    assert_eq!(run.session.scope_ref, WORKER);
    assert_eq!(run.session.runner.as_deref(), Some("broca"));
    assert_eq!(run.session.subject, DescribedSubject::Sidekick);

    assert!(store.described_scope("run:run-one", 100).unwrap().is_none());
    end(&store, WORKER, Some(20));
    assert!(store.described_scope("run:run-one", 10).unwrap().is_none());
    assert!(store.described_scope(WORKER, 10).unwrap().is_none());
    assert!(store
        .described_scope("dddddddddddddddddddddddddddddddd", 10)
        .unwrap()
        .is_none());
}

#[test]
fn a_replaced_plan_keeps_its_own_first_description() {
    let (_scratch, store) = store();
    let (one, two) = (plan('1'), plan('2'));
    record(&store, HEAD, 3, &one, 10);
    record(&store, HEAD, 3, &two, 20);
    assert_eq!(newest(&store, HEAD), Some(two.clone()));
    assert!(store.session_description_is_newest(HEAD, 3, &two).unwrap());
    assert!(!store.session_description_is_newest(HEAD, 3, &one).unwrap());

    // The same plan again in the same epoch: readers kept the first answer.
    store
        .record_session_description(HEAD, 3, &description(&one, "other"), 30)
        .unwrap();
    assert_eq!(newest(&store, HEAD), Some(one.clone()));
    let first = store.session_description(HEAD, &one).unwrap().unwrap();
    assert_eq!(first.role_contract.as_deref(), Some("one"));

    // Another epoch is another session.
    store
        .record_session_description(HEAD, 4, &description(&one, "other"), 40)
        .unwrap();
    let next = store.session_description(HEAD, &one).unwrap().unwrap();
    assert_eq!(next.role_contract.as_deref(), Some("other"));
}

#[test]
fn a_refused_plan_is_not_the_applied_one() {
    let (_scratch, store) = store();
    let (one, two) = (plan('1'), plan('2'));
    let applied = |store: &AlfonsoCoreStore| {
        store
            .applied_session_description(WORKER)
            .unwrap()
            .map(|found| found.plan_id)
    };
    assert_eq!(applied(&store), None);
    record(&store, WORKER, 1, &one, 10);
    assert_eq!(applied(&store), Some(one.clone()));
    store
        .mark_session_description_applied(WORKER, &one, 11)
        .unwrap();
    record(&store, WORKER, 1, &two, 20);
    assert_eq!(applied(&store), Some(one));
    store
        .mark_session_description_applied(WORKER, &two, 21)
        .unwrap();
    assert_eq!(applied(&store), Some(two));
}

#[test]
fn a_plan_from_before_the_records_does_not_replace_a_newer_one() {
    let (_scratch, store) = store();
    let (old, new) = (plan('1'), plan('2'));
    let keep = |plan_id: &str| {
        store
            .keep_session_description(WORKER, 1, &description(plan_id, "one"), true, 30)
            .unwrap()
    };
    record(&store, WORKER, 1, &new, 20);
    keep(&old);
    assert_eq!(newest(&store, WORKER), Some(new.clone()));
    assert_eq!(kept(&store, WORKER), [old, new]);

    store
        .keep_session_description(HEAD, 3, &description(&plan('3'), "one"), false, 30)
        .unwrap();
    assert_eq!(newest(&store, HEAD), Some(plan('3')));
}

#[test]
fn a_record_goes_sixty_days_after_it_was_replaced() {
    let (_scratch, store) = store();
    record(&store, HEAD, 3, &plan('1'), 10);
    record(&store, HEAD, 3, &plan('2'), 20);
    let prune = |now| store.prune_session_descriptions(now, 100).unwrap();
    assert_eq!(prune(20 + REPLACED_KEPT_MS), 0);
    assert_eq!(prune(21 + REPLACED_KEPT_MS), 1);
    // The newest record of a live scope stays, however old it is.
    assert_eq!(prune(i64::MAX / 2), 0);
    assert_eq!(kept(&store, HEAD), [plan('2')]);
}

#[test]
fn the_plan_a_live_session_runs_under_stays_when_a_newer_one_was_refused() {
    let (_scratch, store) = store();
    record(&store, WORKER, 1, &plan('1'), 10);
    store
        .mark_session_description_applied(WORKER, &plan('1'), 11)
        .unwrap();
    record(&store, WORKER, 1, &plan('2'), 20);
    let late = 21 + REPLACED_KEPT_MS;
    assert_eq!(store.prune_session_descriptions(late, 100).unwrap(), 0);
    store
        .mark_session_description_applied(WORKER, &plan('2'), late)
        .unwrap();
    assert_eq!(store.prune_session_descriptions(late, 100).unwrap(), 1);
    assert_eq!(kept(&store, WORKER), [plan('2')]);
}

#[test]
fn all_records_go_thirty_days_after_their_scope_ended() {
    let (_scratch, store) = store();
    for (byte, now) in [('1', 10), ('2', 20)] {
        record(&store, WORKER, 1, &plan(byte), now);
        record(&store, QUICK, 1, &plan(byte), now);
    }
    end(&store, WORKER, Some(1_000));
    let prune = |now| store.prune_session_descriptions(now, 100).unwrap();
    assert_eq!(prune(1_000 + ENDED_KEPT_MS), 0);
    // A worker that is revived is a live scope again.
    end(&store, WORKER, None);
    assert_eq!(prune(1_001 + ENDED_KEPT_MS), 0);
    end(&store, WORKER, Some(1_000));
    assert_eq!(prune(1_001 + ENDED_KEPT_MS), 2);
    assert!(kept(&store, WORKER).is_empty());

    assert_eq!(kept(&store, QUICK).len(), 2);
    let released = crate::now_ms();
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE quick_sessions SET scope_live=0 WHERE scope=?1",
                [QUICK],
            )
        })
        .unwrap();
    assert_eq!(
        prune(released - 2_000 + ENDED_KEPT_MS),
        1,
        "the replaced one"
    );
    assert_eq!(prune(released + 60_000 + ENDED_KEPT_MS), 1);

    // The scope's own row may be deleted before its records.
    record(&store, HEAD, 3, &plan('1'), 10);
    store
        .with_conn(|conn| conn.execute("DELETE FROM session_scope WHERE scope_ref=?1", [HEAD]))
        .unwrap();
    assert_eq!(prune(2 + ENDED_KEPT_MS), 1);
}

#[test]
fn a_pass_deletes_at_most_its_limit() {
    let (_scratch, store) = store();
    for (index, byte) in ('1'..='6').enumerate() {
        record(&store, HEAD, 3, &plan(byte), index as i64);
    }
    let late = 100 + REPLACED_KEPT_MS;
    assert_eq!(store.prune_session_descriptions(late, 2).unwrap(), 2);
    assert_eq!(store.prune_session_descriptions(late, 100).unwrap(), 3);
}

#[test]
fn the_records_follow_a_fonso_that_takes_another_ref() {
    let (_scratch, store) = store();
    let moved = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee";
    record(&store, HEAD, 3, &plan('1'), 10);
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE session_scope SET scope_ref=?2,parent_ref=NULL WHERE scope_ref=?1",
                [HEAD, moved],
            )
        })
        .unwrap();
    assert!(kept(&store, HEAD).is_empty());
    assert_eq!(newest(&store, moved), Some(plan('1')));
}

#[test]
fn a_package_is_named_without_its_version() {
    let choice = |id: &str, source| WorkerRoleChoice {
        id: id.into(),
        digest: None,
        source,
        agent_id: None,
    };
    assert_eq!(
        package_of(&choice("builtin:mason", WorkerRoleSource::Builtin)),
        None
    );
    for source in [WorkerRoleSource::Computer, WorkerRoleSource::Persona] {
        assert_eq!(
            package_of(&choice("@example/role-a@1.2.3", source)),
            Some(("@example/role-a".into(), Some("1.2.3".into())))
        );
    }
    assert_eq!(
        package_of(&choice("@example/role-a", WorkerRoleSource::Computer)),
        Some(("@example/role-a".into(), None))
    );
}

#[test]
fn every_read_goes_by_key_and_the_retention_by_its_indexes() {
    let (_scratch, store) = store();
    store
        .with_read(|conn| {
            for (name, sql) in [
                ("scope", SCOPE_SQL),
                ("quick scope", QUICK_SCOPE_SQL),
                ("run", RUN_SQL),
                ("description", DESCRIPTION_SQL),
                ("applied", APPLIED_SQL),
                ("ownership", OWNERSHIP_SQL),
                ("agent name", AGENT_NAME_SQL),
                ("project name", PROJECT_NAME_SQL),
                ("head binding", HEAD_BINDING_SQL),
                ("head applied", HEAD_APPLIED_SQL),
                ("head journal plan", HEAD_JOURNAL_PLAN_SQL),
                ("seat plan", SEAT_PLAN_SQL),
                ("seat role", SEAT_ROLE_SQL),
                ("expired", EXPIRED_SQL),
            ] {
                let plan = conn
                    .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                    .query_map(
                        rusqlite::params_from_iter(std::iter::repeat_n(
                            0,
                            conn.prepare(sql)?.parameter_count(),
                        )),
                        |row| row.get::<_, String>(3),
                    )?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                eprintln!("{name}: {plan:#?}");
                for step in &plan {
                    // Only the retention reads a list, the one that its two
                    // indexed halves gave it.
                    let own_rows = step.starts_with("SCAN (subquery");
                    assert!(!step.starts_with("SCAN") || own_rows, "{name}: {plan:#?}");
                }
            }
            Ok(())
        })
        .unwrap();
}
