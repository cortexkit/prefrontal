//! What catalog flow reconciliation sends to Basal after a head plan rebuild,
//! for a Fonso whose persona lists a flow that Basal serves as a template.

use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use prefrontal_core_store::runner_head::RunnerHeadBinding;
use tokio::sync::watch;

use super::*;

/// How Basal answers `flow.templates`.
#[derive(Clone)]
enum Templates {
    Rows(Vec<Value>),
    Refused,
    NoAnswer,
}

/// Basal after the automatic move: it covers every ensure except the ones
/// for `WATCH_FILE` while that flow has no per-Fonso copy to give.
struct Installed {
    templates: Mutex<Templates>,
    refuse_watch_file: AtomicBool,
    calls: Mutex<Vec<Value>>,
}

struct InstalledDialer(Arc<Installed>);

impl BasalCoreDialer for InstalledDialer {
    fn open_core(&self) -> BoxFuture<'_, Result<Arc<dyn FlowRoute>, RouteOpenFailure>> {
        Box::pin(async { Ok(self.0.clone() as Arc<dyn FlowRoute>) })
    }
}

impl FlowRoute for Installed {
    fn call(&self, body: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>, FlowCallFailure>> {
        Box::pin(async move {
            let request: Value = serde_json::from_slice(&body).unwrap();
            self.calls.lock().unwrap().push(request.clone());
            if request["method"] == "flow.templates" {
                let templates = self.templates.lock().unwrap().clone();
                return match templates {
                    Templates::Rows(rows) => {
                        Ok(serde_json::to_vec(&json!({"result": {"templates": rows}})).unwrap())
                    }
                    Templates::Refused => Err(FlowCallFailure::Refused(ErrorBody::new(
                        "not_permitted",
                        "flow.templates is not available to this caller",
                    ))),
                    Templates::NoAnswer => std::future::pending().await,
                };
            }
            assert_eq!(request["method"], "flow.instance.ensure");
            let package = request["params"]["package"].as_str().unwrap();
            if package == mapped_id(WATCH_FILE).unwrap()
                && self.refuse_watch_file.load(Ordering::Relaxed)
            {
                return Err(FlowCallFailure::Refused(
                    serde_json::from_value(template_refusal(package)).unwrap(),
                ));
            }
            let sample: Value = serde_json::from_str(include_str!(
                "../../../../../../../../test-vectors/basal-reader-checks/catalog-flows-require-covered-v1/ensure-require-covered.json"
            ))
            .unwrap();
            let mut response = sample["response"].clone();
            response["result"]["generation"] = request["params"]["generation"].clone();
            response["result"]["seq"] = request["params"]["generation"].clone();
            Ok(serde_json::to_vec(&response).unwrap())
        })
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

fn no_default() -> Value {
    template_row(
        WATCH_FILE,
        json!([{"name": "path", "type": "path", "required": true}]),
    )
}

fn all_defaults() -> Value {
    template_row(
        WATCH_FILE,
        json!([{"name": "path", "type": "path", "required": true, "default": "notes.md"}]),
    )
}

/// A Fonso that already moved to the catalog SWE head, with `WATCH_FILE`
/// recorded as a template it has no copy of.
async fn moved_fonso() -> (Arc<ManagerRuntime>, String, BasalCoreClient, Arc<Installed>) {
    let runtime = crate::manager_runtime::tests::runtime();
    let agent = unsaved_builtin_head(&runtime);
    let root = runtime.data_dir().unwrap();
    let consumer = publish_catalog(&runtime, root, &check_in_pins(root)).await;
    let (client, moving) = basal(&runtime, &agent, false);
    *moving.templates.lock().unwrap() = Some(json!({"templates": [no_default()]}));
    runtime.rollout_swe_head_catalog(&consumer, &client).await;
    assert_eq!(watch_file(&runtime, &agent), skipped(1));

    let basal = Arc::new(Installed {
        templates: Mutex::new(Templates::Rows(vec![no_default()])),
        refuse_watch_file: AtomicBool::new(true),
        calls: Mutex::default(),
    });
    let client = BasalCoreClient::new(Arc::new(InstalledDialer(basal.clone())));
    (runtime, agent, client, basal)
}

/// The desired row for `WATCH_FILE`:
/// (desired, generation, answered, last error).
type Row = (String, i64, bool, Option<String>);

fn watch_file(runtime: &ManagerRuntime, agent: &str) -> Row {
    runtime
        .store
        .with_board_write_for_test(|c| {
            c.query_row(
                "SELECT desired,generation,answered,last_error_code FROM agent_catalog_flow_desired
                 WHERE agent_id=?1 AND package=?2",
                [agent, WATCH_FILE],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
        })
        .unwrap()
}

fn skipped(generation: i64) -> Row {
    ("absent".into(), generation, true, Some("template".into()))
}

fn refused(generation: i64) -> Row {
    (
        "on".into(),
        generation,
        true,
        Some("catalog_copy_not_covered".into()),
    )
}

/// Compose this Fonso's plan input from the installed catalog and record a
/// plan built from it, which is what a head plan rebuild commits.
fn rebuild(runtime: &ManagerRuntime, agent: &str) {
    let root = runtime.data_dir().unwrap();
    let guard = runtime
        .capture_head_plan_input(agent, root)
        .unwrap()
        .unwrap()
        .guard;
    assert!(guard.projection.is_some() && guard.persona.is_some());
    let plan = json!({"tool_items": [], "system_text_items": [],
        "readers": ["thalamus-harness", "occipital"],
        "senders": [{"provider": "occipital", "succeeds": "thalamus-harness"}]});
    runtime
        .store
        .record_rechecked_runner_head_plan_mode(
            &RunnerHeadBinding {
                agent_id: agent.into(),
                runner_module: "thalamus-harness".into(),
                harness: "opencode2".into(),
                native_session: "ses_options".into(),
                project_root: root.display().to_string(),
                model: json!({"provider": "openai", "id": "gpt-5.6-sol"}),
                plan_identity: "template-replay-plan".into(),
                plan,
                host_started_at_ms: None,
                adopted_at_ms: None,
            },
            false,
            30,
            Some(&guard),
            None,
        )
        .unwrap();
}

/// Let the follower do everything it can without time passing, then return
/// how often it read `flow.templates` and which packages it ensured.
async fn follow(
    follower: &mut Pin<Box<impl Future<Output = ()>>>,
    basal: &Installed,
) -> (usize, Vec<String>) {
    for _ in 0..8 {
        assert!(futures_util::poll!(follower.as_mut()).is_pending());
        tokio::task::yield_now().await;
    }
    let calls = std::mem::take(&mut *basal.calls.lock().unwrap());
    let reads = calls
        .iter()
        .filter(|call| call["method"] == "flow.templates")
        .count();
    let mut ensured: Vec<_> = calls
        .iter()
        .filter(|call| call["method"] == "flow.instance.ensure")
        .map(|call| call["params"]["package"].as_str().unwrap().to_owned())
        .collect();
    ensured.sort();
    (reads, ensured)
}

fn mapped(packages: &[&str]) -> Vec<String> {
    let mut ids: Vec<_> = packages.iter().map(|p| mapped_id(p).unwrap()).collect();
    ids.sort();
    ids
}

#[tokio::test]
async fn catalog_rebuild_does_not_ensure_a_flow_served_only_as_a_template() {
    let (runtime, agent, client, basal) = moved_fonso().await;
    tokio::time::pause();
    let (_selection, selections) = watch::channel(0);
    let mut follower = Box::pin(runtime.follow_catalog_flow_changes(selections, &client));
    let automatic = mapped(&[BOARD, DOCS, CHECK_IN]);

    for _ in 0..2 {
        rebuild(&runtime, &agent);
        assert_eq!(
            follow(&mut follower, &basal).await,
            (1, automatic.clone()),
            "a rebuild replays the running copies and asks once which flows are templates"
        );
        assert_eq!(watch_file(&runtime, &agent), skipped(1));
    }

    // While the read fails, nothing shows that this is still a template, so
    // the ensure is sent and its refusal recorded.
    *basal.templates.lock().unwrap() = Templates::Refused;
    rebuild(&runtime, &agent);
    assert_eq!(
        follow(&mut follower, &basal).await,
        (1, mapped(&[BOARD, DOCS, CHECK_IN, WATCH_FILE]))
    );
    assert_eq!(watch_file(&runtime, &agent), refused(2));

    // A later rebuild must not repeat a refused ensure for a template.
    *basal.templates.lock().unwrap() = Templates::Rows(vec![no_default()]);
    for _ in 0..2 {
        rebuild(&runtime, &agent);
        assert_eq!(follow(&mut follower, &basal).await, (1, automatic.clone()));
        assert_eq!(watch_file(&runtime, &agent), refused(2));
    }

    // Nothing is due, so time passing alone makes no call and no store read.
    let before = runtime.store.connection_access_call_count();
    tokio::time::advance(Duration::from_secs(3600)).await;
    assert_eq!(follow(&mut follower, &basal).await, (0, vec![]));
    assert_eq!(runtime.store.connection_access_call_count(), before);

    // A new version whose settings all have defaults runs one copy per Fonso.
    *basal.templates.lock().unwrap() = Templates::Rows(vec![all_defaults()]);
    basal.refuse_watch_file.store(false, Ordering::Relaxed);
    rebuild(&runtime, &agent);
    assert_eq!(
        follow(&mut follower, &basal).await,
        (1, mapped(&[BOARD, DOCS, CHECK_IN, WATCH_FILE]))
    );
    assert_eq!(watch_file(&runtime, &agent), ("on".into(), 2, true, None));
}

#[tokio::test]
async fn catalog_rebuild_ensures_a_flow_not_clearly_served_as_a_template() {
    for templates in [
        Templates::Refused,
        Templates::NoAnswer,
        Templates::Rows(vec![]),
        Templates::Rows(vec![no_default(), all_defaults()]),
        Templates::Rows(vec![all_defaults()]),
    ] {
        let (runtime, agent, client, basal) = moved_fonso().await;
        tokio::time::pause();
        let unanswered = matches!(templates, Templates::NoAnswer);
        *basal.templates.lock().unwrap() = templates;
        let (_selection, selections) = watch::channel(0);
        let mut follower = Box::pin(runtime.follow_catalog_flow_changes(selections, &client));

        rebuild(&runtime, &agent);
        let (reads, mut ensured) = follow(&mut follower, &basal).await;
        assert_eq!(reads, 1);
        if unanswered {
            assert_eq!(
                ensured,
                mapped(&[BOARD, DOCS, CHECK_IN]),
                "running copies don't wait for the template read"
            );
            tokio::time::advance(Duration::from_secs(6)).await;
            let (reads, late) = follow(&mut follower, &basal).await;
            assert_eq!(reads, 0);
            ensured.extend(late);
            ensured.sort();
        }
        assert_eq!(ensured, mapped(&[BOARD, DOCS, CHECK_IN, WATCH_FILE]));
        assert_eq!(watch_file(&runtime, &agent), refused(2));
        tokio::time::resume();
    }
}
