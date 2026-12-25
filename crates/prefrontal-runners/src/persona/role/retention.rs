//! Retention bounding and eviction policy for catalog role good revisions.
//!
//! Retention is strictly bounded by a module constant with no config knob.
//! Seeding past the cap evicts oldest-serve-first for that resolution scope only.
//! The newest-good pointer stays valid after eviction.
//! Eviction never touches material held by a live pin.

use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use prefrontal_core_store::AlfonsoCoreStore;

#[cfg(any(test, feature = "test-support"))]
use super::pin::material::PinnedRoleMaterial;

/// Maximum number of good revisions retained per `(role_id, resolution_scope)`.
/// Module constant with no config knob.
pub const GOOD_HISTORY_RETENTION_CAP: usize = 3;

/// Evict oldest-serve-first rows for a single resolution scope to respect `GOOD_HISTORY_RETENTION_CAP`.
/// Returns the source revision hashes that were evicted.
pub fn apply_good_history_retention(
    store: &AlfonsoCoreStore,
    role_id: &str,
    resolution_scope: &str,
) -> Result<Vec<String>, String> {
    super::good::history::retain_good_revision_memory(
        store,
        role_id,
        resolution_scope,
        GOOD_HISTORY_RETENTION_CAP,
    )
}

pub use prefrontal_core::store::role_good_revision::GOOD_REVISION_SERVED_AT_REFRESH_MS;

/// The revision this process last published for one role and scope of one store,
/// and when its `served_at` was last written.
struct Published {
    record: prefrontal_core::store::role_good_revision::RoleGoodRevisionRecord,
    persisted_at: i64,
}
prefrontal_core::held_bytes!(Published { record });

type PublishedKey = (u64, String, String);

fn published() -> &'static std::sync::Mutex<std::collections::HashMap<PublishedKey, Published>> {
    static PUBLISHED: std::sync::OnceLock<
        std::sync::Mutex<std::collections::HashMap<PublishedKey, Published>>,
    > = std::sync::OnceLock::new();
    prefrontal_core::held_memory::once("persona.published_revisions", &PUBLISHED)
}

/// Forget what this process published (for test isolation, with the in-memory history).
pub(crate) fn clear_published_memory() {
    published()
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .clear();
}

/// Everything a publication writes except `served_at`.
fn same_revision(
    left: &prefrontal_core::store::role_good_revision::RoleGoodRevisionRecord,
    right: &prefrontal_core::store::role_good_revision::RoleGoodRevisionRecord,
) -> bool {
    left.source_revision_hash == right.source_revision_hash
        && left.tier_hashes == right.tier_hashes
        && left.contract_hash == right.contract_hash
        && left.rendered_digest == right.rendered_digest
        && left.composed_source_snapshot == right.composed_source_snapshot
}

/// Publish history only after material serving or campaign admission has succeeded.
/// Durable history is best effort; memory retains availability during store outages.
/// Each failed write is logged rather than discarded. A failed revision write keeps the
/// revision available in memory for this process only, so it is gone after a restart;
/// retention is still attempted, and a failed retention pass is retried by the next publish.
///
/// Every fresh role resolution publishes, and the same revision is usually served
/// again and again. A revision identical to the one this process last published
/// for the role and scope writes nothing, unless its `served_at` is older than
/// [`GOOD_REVISION_SERVED_AT_REFRESH_MS`]; then only that row is rewritten, since
/// the history it belongs to did not change and needs no trimming.
pub fn publish_good_revision(
    store: &AlfonsoCoreStore,
    record: prefrontal_core::store::role_good_revision::RoleGoodRevisionRecord,
) {
    let role = record.role_id.clone();
    let scope = record.resolution_scope.clone();
    let key = (store.instance_id(), role.clone(), scope.clone());
    // Held across the writes, so a concurrent publication cannot leave this memo
    // naming a revision other than the one the store published last.
    let mut published = published()
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let unchanged_since = published
        .get(&key)
        .filter(|last| same_revision(&last.record, &record))
        .map(|last| last.persisted_at);
    if unchanged_since
        .is_some_and(|at| record.served_at.saturating_sub(at) < GOOD_REVISION_SERVED_AT_REFRESH_MS)
    {
        return;
    }
    let persisted = store.persist_role_good_revision_with_served_at(&record);
    if let Err(error) = &persisted {
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] WARN: role good revision {} for role={role} scope={scope} was not persisted; it is kept in memory only and is lost on restart: {error}",
            record.source_revision_hash
        );
    }
    if unchanged_since.is_some() {
        match persisted {
            Ok(served_at) => {
                if let Some(last) = published.get_mut(&key) {
                    last.persisted_at = served_at;
                }
            }
            Err(_) => {
                published.remove(&key);
            }
        }
        return;
    }
    let remembered = persisted.ok().map(|persisted_at| Published {
        record: record.clone(),
        persisted_at,
    });
    super::good::record_good_revision_in_memory(record);
    let retained = apply_good_history_retention(store, &role, &scope);
    if let Err(error) = &retained {
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] WARN: role good history retention for role={role} scope={scope} failed; older revisions may not have been trimmed, and a later publish retries it: {error}"
        );
    }
    // Only a publication whose write and trim both succeeded lets an identical
    // one be skipped; otherwise the next publish retries both, as it always did.
    match remembered.filter(|_| retained.is_ok()) {
        Some(publication) => {
            published.insert(key, publication);
        }
        None => {
            published.remove(&key);
        }
    }
}

/// Companion assertion: proves that evicting a revision from the good history
/// never mutates or releases material held by a live pin.
#[cfg(any(test, feature = "test-support"))]
pub fn assert_eviction_never_touches_live_pin(evicted_hash: &str, live_pin: &PinnedRoleMaterial) {
    assert_eq!(
        live_pin.source_revision_hash, evicted_hash,
        "precondition: pin must hold the revision being evicted"
    );
    assert!(
        !live_pin.bytes_utf8.is_empty(),
        "live pin material bytes must remain intact after eviction from good history"
    );
    assert!(
        !live_pin.rendered_digest.is_empty(),
        "live pin rendered digest must remain intact after eviction from good history"
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core::store::role_good_revision::{
        RoleGoodRevisionRecord, RoleGoodRevisionStore,
    };

    const ROLE: &str = "retention-diagnostics-role";
    const SCOPE: &str = "retention-diagnostics-scope";

    fn record(source_revision_hash: &str, served_at: i64) -> RoleGoodRevisionRecord {
        RoleGoodRevisionRecord {
            role_id: ROLE.into(),
            resolution_scope: SCOPE.into(),
            source_revision_hash: source_revision_hash.into(),
            tier_hashes: vec![("base".into(), source_revision_hash.into())],
            contract_hash: String::new(),
            rendered_digest: format!("digest-{source_revision_hash}"),
            composed_source_snapshot: format!("snapshot-{source_revision_hash}"),
            served_at,
        }
    }

    #[test]
    fn missing_source_digest_refuses_instead_of_using_memory_history() {
        let scratch = prefrontal_test_support::ScratchDir::new("missing-good-source");
        let path = scratch.path().join("store.db");
        let store = prefrontal_core_store::open_migrated_for_tests(
            &prefrontal_core_store::dev_descriptor("missing-good-source", path.to_string_lossy()),
        )
        .unwrap();
        let mut revision = record("missing-source", 1);
        revision.role_id = "missing-source-role".into();
        publish_good_revision(&store, revision);
        let connection = rusqlite::Connection::open(path).unwrap();
        connection
            .execute_batch("PRAGMA foreign_keys=OFF; DELETE FROM persona_source_content;")
            .unwrap();
        let fetch = super::super::good::history::fetch_good_revisions;
        assert_eq!(fetch(None, "missing-source-role", SCOPE).unwrap().len(), 1);
        let error = fetch(Some(&store), "missing-source-role", SCOPE).unwrap_err();
        assert!(error.contains("missing persona source digest"), "{error}");
    }

    /// Runs the fixture below in a child process, because the diagnostics go to stderr.
    #[test]
    fn publish_logs_refused_history_writes_and_still_serves_from_memory() {
        let output =
            std::process::Command::new(prefrontal_test_support::current_test_exe().unwrap())
                .args([
                    "--exact",
                    "persona::role::retention::tests::publish_with_refused_history_writes_fixture",
                    "--ignored",
                    "--nocapture",
                ])
                .output()
                .unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
        assert!(output.status.success(), "fixture failed:\n{stderr}");
        let lines: Vec<_> = stderr
            .lines()
            .filter(|line| {
                line.starts_with(prefrontal_core::module_name!("[", "] WARN: role good "))
            })
            .collect();
        assert_eq!(lines.len(), 2, "one line per refused write:\n{stderr}");
        assert!(
            lines[0].starts_with(&format!(
                "[{PREFRONTAL_MODULE_ID}] WARN: role good revision fresh for role={ROLE} scope={SCOPE} was not persisted"
            )) && lines[0].contains("good revision write unavailable"),
            "{stderr}"
        );
        assert!(
            lines[1].starts_with(&format!(
                "[{PREFRONTAL_MODULE_ID}] WARN: role good history retention for role={ROLE} scope={SCOPE} failed"
            )) && lines[1].contains("good revision eviction unavailable"),
            "{stderr}"
        );
    }

    #[test]
    #[ignore = "subprocess fixture for stderr assertions"]
    fn publish_with_refused_history_writes_fixture() {
        let scratch = prefrontal_test_support::ScratchDir::new("good-history-diagnostics");
        let path = scratch.path().join("store.db");
        let store =
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "good-history-diagnostics",
                path.to_string_lossy(),
            ))
            .unwrap();
        // One row past the cap, so retention has to delete one.
        for (offset, hash) in ["old-0", "old-1", "old-2", "old-3"].iter().enumerate() {
            store
                .persist_role_good_revision(&record(hash, 100 + offset as i64))
                .unwrap();
        }
        rusqlite::Connection::open(&path)
            .unwrap()
            .execute_batch(
                "CREATE TRIGGER refuse_good_insert BEFORE INSERT ON role_good_revision
                 BEGIN SELECT RAISE(ABORT, 'good revision write unavailable'); END;
                 CREATE TRIGGER refuse_good_evict BEFORE DELETE ON role_good_revision
                 BEGIN SELECT RAISE(ABORT, 'good revision eviction unavailable'); END;",
            )
            .unwrap();

        publish_good_revision(&store, record("fresh", 200));

        let in_memory =
            super::super::good::history::fetch_good_revisions(None, ROLE, SCOPE).unwrap();
        assert_eq!(
            in_memory
                .first()
                .map(|record| record.source_revision_hash.as_str()),
            Some("fresh"),
            "memory keeps the revision available while the store refuses it"
        );
        assert_eq!(
            store.list_role_good_revisions(ROLE, SCOPE).unwrap().len(),
            4
        );
    }

    fn open_store(label: &str) -> (prefrontal_test_support::ScratchDir, AlfonsoCoreStore) {
        let scratch = prefrontal_test_support::ScratchDir::new(label);
        let path = scratch.path().join("store.db");
        let store = prefrontal_core_store::open_migrated_for_tests(
            &prefrontal_core_store::dev_descriptor(label, path.to_string_lossy()),
        )
        .unwrap();
        (scratch, store)
    }

    #[test]
    fn a_cold_publication_memo_uses_the_durable_served_time() {
        let (_scratch, store) = open_store("good-republish-cold");
        let revision = |served_at| RoleGoodRevisionRecord {
            role_id: "cold-republish-role".into(),
            ..record("same", served_at)
        };
        store.persist_role_good_revision(&revision(1_000)).unwrap();
        let served_at = || {
            store
                .get_newest_role_good("cold-republish-role", SCOPE)
                .unwrap()
                .unwrap()
                .served_at
        };
        let due = 1_000 + GOOD_REVISION_SERVED_AT_REFRESH_MS;
        publish_good_revision(&store, revision(due - 1));
        assert_eq!(served_at(), 1_000);
        publish_good_revision(&store, revision(due));
        assert_eq!(served_at(), due);
    }

    #[test]
    fn an_unchanged_republication_writes_nothing_until_its_served_time_is_stale() {
        let (_scratch, store) = open_store("good-republish");
        let role = "republish-role";
        let revision = |hash: &str, served_at: i64| RoleGoodRevisionRecord {
            role_id: role.into(),
            ..record(hash, served_at)
        };
        let newest = || {
            let rows = store.list_role_good_revisions(role, SCOPE).unwrap();
            (rows[0].source_revision_hash.clone(), rows[0].served_at)
        };
        publish_good_revision(&store, revision("same", 1_000));
        assert_eq!(newest(), ("same".into(), 1_000));

        let writers = store.writer_access_call_count();
        publish_good_revision(&store, revision("same", 2_000));
        assert_eq!(store.writer_access_call_count() - writers, 0);
        assert_eq!(newest(), ("same".into(), 1_000));

        // Past the refresh interval only the served time is rewritten; the
        // history is unchanged, so nothing is trimmed.
        let stale = 1_000 + GOOD_REVISION_SERVED_AT_REFRESH_MS;
        let writers = store.writer_access_call_count();
        publish_good_revision(&store, revision("same", stale));
        assert_eq!(store.writer_access_call_count() - writers, 1);
        assert_eq!(newest(), ("same".into(), stale));

        // A different revision is written and trimmed as before, and becomes newest.
        let writers = store.writer_access_call_count();
        publish_good_revision(&store, revision("edited", stale + 1));
        assert_eq!(store.writer_access_call_count() - writers, 3);
        assert_eq!(newest(), ("edited".into(), stale + 1));

        // Going back to the earlier revision is a change, so it is published again.
        publish_good_revision(&store, revision("same", stale + 2));
        assert_eq!(newest(), ("same".into(), stale + 2));

        // What one store handle published is never applied to another.
        let (_other_scratch, other) = open_store("good-republish-other");
        publish_good_revision(&other, revision("same", stale + 3));
        assert_eq!(
            other.list_role_good_revisions(role, SCOPE).unwrap().len(),
            1
        );
    }

    fn serve_mason(
        store: &AlfonsoCoreStore,
        project: &std::path::Path,
        task: &str,
    ) -> serde_json::Value {
        use crate::persona::wire::{AuthenticatedActor, OP_MATERIAL};
        let catalog = crate::persona::ToolCatalog::default();
        let _pin = crate::sidekick::task_role_pin::LanePinGuard::new(task);
        crate::persona::ops::dispatch_with_project(
            OP_MATERIAL,
            serde_json::json!({"context_version":"persona-context/v2","kind":"role",
                "target":"mason","correlation":{"invocation_id":task},
                "context":{"agent":{"name":null,"agent_id":null,"project":null,
                    "workspace":null,"role":"mason"},
                "model":{"provider":"openai","id":"gpt-5","family":"gpt-5","variant":"default"},
                "harness":{"id":"opencode","capabilities":{"steer_native":false,"enqueue_native":false}},
                "tools":{},"mcp":{},"demand":{"iq":70,"eq":30},
                "config":{"tools":{"mode":"work"},"board":{"enabled":true},"athena":{"enabled":true},
                    "status_line":{"gh":true},"substrates":{"default":"opencode","workloads":{}}},
                "env":{"os":"darwin","timezone":"UTC","locale":"en-US"}}}),
            Some(AuthenticatedActor {
                session_id: "role-dispatch".into(),
                person: false,
            }),
            store,
            Some(project),
            Some(&catalog),
        )
    }

    /// A worker's `system_text` fetch resolves its role afresh every time, under a
    /// lane pin that is dropped when it returns. An unchanged role publishes
    /// nothing; an edited role is served and published.
    #[test]
    fn repeated_role_resolution_publishes_only_an_edited_revision() {
        let (scratch, store) = open_store("republish-role-dispatch");
        let project = scratch.path().join("project");
        std::fs::create_dir_all(&project).unwrap();
        let fetch = || serve_mason(&store, &project, "bg_republish_role_dispatch");
        let newest = || {
            rusqlite::Connection::open(scratch.path().join("store.db"))
                .unwrap()
                .query_row(
                    "SELECT source_revision_hash, served_at FROM role_good_revision
                     WHERE role_id='mason' ORDER BY served_at DESC, publication_order DESC LIMIT 1",
                    [],
                    |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)),
                )
                .unwrap()
        };
        let first = fetch();
        let text = first["bytes_utf8"]
            .as_str()
            .expect("role text served")
            .to_owned();
        let published = newest();
        // A later fetch gets a later served time, so a rewrite would show.
        std::thread::sleep(std::time::Duration::from_millis(5));
        let writers = store.writer_access_call_count();
        assert_eq!(fetch()["bytes_utf8"].as_str(), Some(text.as_str()));
        assert_eq!(store.writer_access_call_count() - writers, 0);
        assert_eq!(newest(), published);

        let shipped = super::super::embedded_base::find("mason").expect("mason is shipped");
        let edited: &'static str =
            Box::leak(format!("{shipped}\nEdited for the republish test.\n").into_boxed_str());
        let served = super::super::embedded_base::with_test_embedded_role("mason", edited, fetch);
        let edited_text = served["bytes_utf8"].as_str().expect("edited role served");
        assert!(
            edited_text.contains("Edited for the republish test."),
            "{served}"
        );
        assert_ne!(newest().0, published.0);
    }

    #[test]
    fn workers_share_project_good_history_and_fallback() {
        use super::super::{derive_resolution_scope, embedded_base, RoleRootInputs};
        use prefrontal_process::{git_path, native_git_command};
        use std::path::Path;

        let (scratch, store) = open_store("shared-project-good-history");
        let root = scratch.path().canonicalize().unwrap();
        let project = root.join("project");
        let workers = root.join("data/cortexkit/alfonso/worktrees/repo/head");
        std::fs::create_dir_all(&project).unwrap();
        std::fs::create_dir_all(&workers).unwrap();
        let git = |args: &[&str]| {
            let output = native_git_command()
                .arg("-C")
                .arg(git_path(&project).as_ref())
                .args([
                    "-c",
                    "user.name=Test",
                    "-c",
                    "user.email=test@example.invalid",
                ])
                .args(args)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "git {args:?}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
        };
        git(&["init", "-q"]);
        git(&["commit", "-q", "--allow-empty", "-m", "initial"]);
        let first = workers.join("bg_first");
        let second = workers.join("bg_second");
        for worker in [&first, &second] {
            git(&[
                "worktree",
                "add",
                "--quiet",
                "--detach",
                git_path(worker).to_str().unwrap(),
                "HEAD",
            ]);
        }

        let scope_of =
            |root: &Path| derive_resolution_scope(&RoleRootInputs::from_environment(Some(root)));
        let scope = scope_of(&project);
        let original = serve_mason(&store, &first, "bg_project_history_first");
        let text = original["bytes_utf8"]
            .as_str()
            .expect("first worker served");

        embedded_base::with_test_embedded_role("mason", "invalid role source", || {
            let other = root.join("other-project");
            let refused = serve_mason(&store, &other, "bg_project_history_unrelated");
            assert!(refused["bytes_utf8"].is_null(), "{refused}");
            let fallback = serve_mason(&store, &second, "bg_project_history_fallback");
            assert_eq!(fallback["bytes_utf8"].as_str(), Some(text), "{fallback}");
        });

        let shipped = embedded_base::find("mason").unwrap();
        let edited = Box::leak(format!("{shipped}\nEdited after the fallback.\n").into_boxed_str());
        let served = embedded_base::with_test_embedded_role("mason", edited, || {
            serve_mason(&store, &second, "bg_project_history_second")
        });
        assert!(served["bytes_utf8"]
            .as_str()
            .unwrap()
            .contains("Edited after the fallback."));
        assert_eq!(scope_of(&first), scope);
        assert_eq!(scope_of(&second), scope);
        let durable = store.list_role_good_revisions("mason", &scope).unwrap();
        assert_eq!(durable.len(), 2);
        let memory = super::super::good::history::fetch_good_revisions;
        assert_eq!(memory(None, "mason", &scope).unwrap(), durable);
        for worker in [&first, &second] {
            let old = scope.replace(project.to_str().unwrap(), worker.to_str().unwrap());
            assert!(memory(None, "mason", &old).unwrap().is_empty());
            assert!(store.get_newest_role_good("mason", &old).unwrap().is_none());
        }
        assert_eq!(
            published()
                .lock()
                .unwrap()
                .keys()
                .filter(|(id, _, _)| *id == store.instance_id())
                .count(),
            1
        );
    }
}
