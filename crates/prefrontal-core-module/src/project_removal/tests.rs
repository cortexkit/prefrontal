use super::*;
use crate::bind_identity_tests::initialized_handler_at;
use crate::desktop_operator_vectors::{bind, exchange};
use prefrontal_core::manager::{ManagerTaskStore, RecordTaskInput};
use sha2::{Digest, Sha256};
use std::{path::PathBuf, sync::Arc};
use subc_client_rs::test_support::ModuleHarness;
use subc_protocol::Principal;

#[path = "receipt_tests.rs"]
mod receipt_flow;

pub(super) const PROJECT: &str = "pj-review-example";
const EMPTY: &str = "pj-empty-example";
pub(super) const COMPUTER: &str = "11111111111111111111111111111111";
pub(super) const NOW: i64 = 1_800_000_000_000;

struct RunnerFixture {
    reviews: std::sync::atomic::AtomicUsize,
    mc_worker_erase: std::sync::atomic::AtomicBool,
}

#[subc_client_rs::async_trait]
impl ReviewPort for RunnerFixture {
    fn now_ms(&self) -> i64 {
        NOW
    }
    fn review_id(&self) -> Result<String, ErrorBody> {
        Ok(format!(
            "{:032x}",
            self.reviews
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                + 1
        ))
    }
    async fn worker_erase_supported(&self) -> bool {
        let provides = if self
            .mc_worker_erase
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            vec![MC_WORKER_ERASE]
        } else {
            vec![]
        };
        mc_worker_erase_supported(&[
            json!({"module_id":"magic-context","capabilities":{"provides":provides}}),
        ])
    }
    async fn description(&self, candidate: &Candidate) -> Option<Value> {
        let mut description = json!({
            "majors":[{"version":"llm-runner/v1","ops":["session.head","session.release"]}],
            "capabilities":["session_retention"], "session_retention":{"max_days":30},
        });
        if candidate.chat.runner == "broca" {
            description["session_retention"]["release_expect"] = json!(true);
        }
        Some(description)
    }
    async fn head(&self, candidate: &Candidate) -> Option<Value> {
        let (state, ordinal) = match candidate.chat.session_id.as_str() {
            "quick-idle" => ("completed", 2),
            "quick-running" => ("active", 3),
            "alfonso:bg_review_done" => ("completed", 4),
            id => panic!("should not request a head for {id}"),
        };
        Some(
            json!({"incarnation":"example-incarnation", "history_version":0, "last_ordinal":ordinal,
            "last_run_state":{"run_id":"example-run", "state":state}}),
        )
    }
}

fn add_quick(state: &CoreState, name: &str) {
    add_quick_on(state, name, "broca", "broca");
}

pub(super) fn add_quick_on(state: &CoreState, name: &str, runner: &str, harness: &str) {
    add_quick_with_project(state, name, runner, harness, Some(PROJECT));
}

fn add_quick_with_project(
    state: &CoreState,
    name: &str,
    runner: &str,
    harness: &str,
    project: Option<&str>,
) {
    let row = StoredSession {
        id: format!("qs_{name}"),
        project_id: project.map(str::to_owned),
        folder: "/example".into(),
        own_folder: project.is_none(),
        persona: "@example/session".into(),
        persona_version: "1.0.0".into(),
        persona_incarnation: "22".repeat(16),
        persona_revision_json: "{}".into(),
        persona_templates_json: "{}".into(),
        title: None,
        person_title: None,
        model_provider: "example".into(),
        model_id: "example".into(),
        model_variant: None,
        model_service_tier: None,
        runner: runner.into(),
        harness: harness.into(),
        session: name.into(),
        scope: format!("quick-session:{name}"),
        scope_epoch: 1,
        restore_folder: None,
        created_at_ms: NOW - 10,
        open_request_key: name.into(),
        context_provider: Some("magic-context".into()),
        last_activity_at_ms: None,
        last_turn_failed: None,
    };
    assert!(state.store.reserve_quick_session(&row, name).unwrap());
    state
        .store
        .finish_quick_session_open(name, &row, "{}", NOW - 10)
        .unwrap();
}

pub(super) fn add_mason(state: &CoreState, id: &str, phase: &str, finished: bool, model: Value) {
    let task = state
        .store
        .record_task(
            &RecordTaskInput {
                background_task_id: id.into(),
                task_state: Some(phase.into()),
                status_snapshot: phase.into(),
                worktree_json: Some(
                    json!({"projectId":PROJECT,"projectIdProvisional":false,
                        "projectIdProvisionalSince":null,"repoRoot":"/example","path":"/example"})
                    .to_string(),
                ),
                model_json: Some(json!({"runner":model}).to_string()),
                ..Default::default()
            },
            NOW - 100,
        )
        .unwrap();
    state
        .store
        .set_task_session(id, id, task.row_version, NOW - 90)
        .unwrap();
    if finished {
        assert!(state.store.mark_finalized(id, NOW - 50).unwrap());
    }
}

fn assert_samples(samples: BTreeMap<&str, Value>) {
    let root = std::env::var_os("PROJECT_REMOVAL_VECTOR_OUT")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors"))
        .join("project-removal-v1");
    let update = std::env::var_os("UPDATE_PROJECT_REMOVAL_VECTORS").is_some();
    if update {
        std::fs::create_dir_all(&root).unwrap();
    }
    for (name, value) in samples {
        let formatted = format!("{}\n", serde_json::to_string_pretty(&value).unwrap());
        if update {
            std::fs::write(root.join(name), formatted).unwrap();
        } else {
            assert_eq!(
                std::fs::read_to_string(root.join(name)).unwrap(),
                formatted,
                "{name}"
            );
        }
    }
    // SHA256SUMS covers every sample in the set, whichever test recorded it.
    let mut names: Vec<_> = std::fs::read_dir(&root)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name.ends_with(".json"))
        .collect();
    names.sort();
    let mut sums = String::new();
    for name in names {
        use std::fmt::Write;
        let bytes = std::fs::read(root.join(&name)).unwrap();
        writeln!(&mut sums, "{:x}  {name}", Sha256::digest(&bytes)).unwrap();
    }
    if update {
        std::fs::write(root.join("SHA256SUMS"), sums).unwrap();
    } else {
        assert_eq!(
            std::fs::read_to_string(root.join("SHA256SUMS")).unwrap(),
            sums
        );
    }
}

#[tokio::test]
async fn project_removal_review_vectors_match_serving_handler() {
    let (handler, _root) = initialized_handler_at();
    let state = handler.state().unwrap();
    state.store.adopt_daemon_machine_id(COMPUTER, NOW).unwrap();
    let runner = Arc::new(RunnerFixture {
        reviews: 0.into(),
        mc_worker_erase: true.into(),
    });
    state
        ._background_tasks
        .project_removal_fixture
        .set(runner.clone())
        .ok()
        .unwrap();
    add_quick(&state, "quick-idle");
    add_quick(&state, "quick-running");
    let broca = json!({"module":"broca","harness":"broca"});
    add_mason(&state, "bg_review_done", "completed", true, broca.clone());
    add_mason(&state, "bg_waiting_review", "completed", false, broca);
    add_mason(
        &state,
        "bg_no_expect",
        "completed",
        true,
        json!({"module":"thalamus-harness","harness":"opencode2"}),
    );
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let (quick, workers) = state.store.project_removal_chats(PROJECT).unwrap();
    assert_eq!((quick.len(), workers.len()), (2, 3));
    let desktop = bind(&mut module, 1111, Principal::Direct).await;
    let reader = bind(
        &mut module,
        1112,
        Principal::Reserved {
            module_id: "astrocyte".into(),
        },
    )
    .await;
    let operator = json!({"principal":"direct","surface":"management","harness":"ck-desktop"});
    let external =
        json!({"principal":"reserved:astrocyte","surface":"management","harness":"ck-desktop"});
    let populated = exchange(
        &mut module,
        desktop,
        &operator,
        REVIEW,
        json!({"project_id":PROJECT}),
    )
    .await;
    let result = &populated["reply"]["result"];
    assert_eq!(result["computer"], COMPUTER, "{populated}");
    assert_eq!(result["held"], json!({"quick_sessions":1,"worker_chats":2}));
    assert_eq!(
        result["groups"][0]["chats"],
        json!([{"runner":"broca","harness":"broca","session_id":"quick-idle"}])
    );
    assert_eq!(
        result["groups"][1]["chats"],
        json!([{"runner":"broca","harness":"broca","session_id":"alfonso:bg_review_done"}])
    );
    assert!(!populated.to_string().contains("incarnation"));
    let kept: Value = serde_json::from_str(
        &state
            .store
            .kept_project_removal_review(result["review_digest"].as_str().unwrap(), PROJECT, NOW)
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        kept["groups"][0]["items"][0]["revision"],
        json!({"incarnation":"example-incarnation","history_version":0,"last_ordinal":2})
    );
    assert_eq!(kept["groups"][1]["items"][0]["revision"]["last_ordinal"], 4);
    let empty = exchange(
        &mut module,
        desktop,
        &operator,
        REVIEW,
        json!({"project_id":EMPTY}),
    )
    .await;
    assert_eq!(empty["reply"]["result"]["groups"], json!([]));
    runner
        .mc_worker_erase
        .store(false, std::sync::atomic::Ordering::Relaxed);
    let unsupported = exchange(
        &mut module,
        desktop,
        &operator,
        REVIEW,
        json!({"project_id":PROJECT}),
    )
    .await;
    assert_eq!(
        unsupported["reply"]["result"]["groups"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(unsupported["reply"]["result"]["held"]["worker_chats"], 3);
    let invalid = exchange(&mut module, desktop, &operator, REVIEW, json!({})).await;
    let unauthorized = exchange(
        &mut module,
        reader,
        &external,
        REVIEW,
        json!({"project_id":PROJECT}),
    )
    .await;
    assert_eq!(invalid["reply"]["code"], "invalid_params", "{invalid}");
    assert_eq!(
        unauthorized["reply"]["code"], "operator_carrier_required",
        "{unauthorized}"
    );
    assert_samples(BTreeMap::from([
        ("review.json", populated),
        ("review-empty.json", empty),
        ("review-refusals.json", json!([invalid, unauthorized])),
    ]));
}

#[test]
fn project_removal_requires_the_whole_revision_and_an_idle_chat() {
    for head in [
        json!({"incarnation":"example","history_version":0}),
        json!({"incarnation":"example","last_ordinal":5}),
        json!({"history_version":0,"last_ordinal":5}),
        json!({"incarnation":"example","history_version":0,"last_ordinal":5,"last_run_state":{"state":"queued"}}),
        json!({"incarnation":"example","history_version":0,"last_ordinal":5,"released":{"at_ms":5}}),
    ] {
        assert_eq!(Revision::idle_head(head), None);
    }
    assert!(Revision::idle_head(
        json!({"incarnation":"example","history_version":0,"last_ordinal":5})
    )
    .is_some());
}
