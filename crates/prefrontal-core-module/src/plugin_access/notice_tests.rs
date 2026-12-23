//! A plugin turned on or off for a Fonso posts one inbox notice to it.

use std::collections::BTreeMap;
use std::sync::Arc;

use cortexkit_role_agent_inbox::post::Attention;
use prefrontal_core_store::agent_registry::{
    AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
};
use prefrontal_core_store::inbox::InboxTarget;
use prefrontal_core_store::runner_head::RunnerHeadBinding;
use serde::Deserialize;
use serde_json::{json, Value};

use super::notices::FAMILY;
use crate::agent_configuration::test_support::{
    plexus_plugin_catalog_sample, use_head_tools_port, use_plugin_fixture, PlexusPluginCatalog,
};
use crate::manager_runtime::ManagerRuntime;
use cortexkit_bus_naming::AccountNames;
use cortexkit_bus_trait::{
    BusError, BusResult, ContentDigest, Message, StreamCursor, StreamDelivery,
};
use prefrontal_base::bus::event_readers::{
    consume, EventCursor, PluginAccessCause, PluginAccessChange, PluginAccessState, ReadFailure,
    Readers, RETRY_DELAY,
};
use std::time::Duration;

mod request_answers;

const PACKAGE: &str = "@cortexkit/plugin-notion";
const TAG: &str = "plugin:cortexkit.notion/v1";
const GUIDE: &str = "tool-plugin-cortexkit-notion-v1";
// Test-only grant instances injected into a body recorded before Plexus shipped them.
const FIRST: &str = "fixture-grant-instance-1";
const SECOND: &str = "fixture-grant-instance-2";

/// A live head Fonso with a runner head binding, whose plugin catalog reads
/// Plexus answers with the recorded reply, its `plugin:zeta/v1` plugin served
/// under Notion's tag. Without `guide` the reply has no capability guide, so
/// knowhow can't serve the plugin's skill.
fn runtime(guide: bool) -> (ManagerRuntime, String) {
    configure_runtime((*crate::manager_runtime::tests::runtime()).clone(), guide)
}

enum Catalog {
    WithGuide,
    WithoutGuide,
    NoTools,
    Malformed,
}

fn set_catalog(runtime: &mut ManagerRuntime, catalog: Catalog) {
    let sample = plexus_plugin_catalog_sample();
    let mut reply: Value =
        serde_json::from_str(&sample["reply"].to_string().replace("plugin:zeta/v1", TAG)).unwrap();
    match catalog {
        Catalog::WithGuide => (),
        Catalog::WithoutGuide => reply["capability_guides"] = json!({}),
        Catalog::NoTools => reply["tools"] = json!([]),
        Catalog::Malformed => reply["tools"] = Value::Null,
    }
    use_head_tools_port(runtime, PlexusPluginCatalog::new(reply));
}

fn configure_runtime(mut runtime: ManagerRuntime, guide: bool) -> (ManagerRuntime, String) {
    set_catalog(
        &mut runtime,
        if guide {
            Catalog::WithGuide
        } else {
            Catalog::WithoutGuide
        },
    );
    let machine = runtime.store.ensure_local_machine_binding().unwrap();
    let agent = runtime
        .store
        .create_agent_row(&CreateAgentRow {
            name: "Plugin notice".into(),
            tag: "plugin-notice".into(),
            role: AgentRole::Head,
            project_id: Some("project-plugin-notice".into()),
            workspace_id: None,
            persona_ref: None,
            residence: AgentResidence {
                machine_id: machine.machine_id,
                harness: ResidenceHarness::OpenCode,
                address_json: json!({"server": "s", "session": "ses_plugin_notice", "version": 1})
                    .to_string(),
                epoch: 0,
                state: ResidenceState::Live,
            },
            created_at_ms: 1,
        })
        .unwrap()
        .agent_id;
    bind_head(&runtime, &agent, "ses_plugin_notice");
    (runtime, agent)
}

fn bind_head(runtime: &ManagerRuntime, agent: &str, session: &str) {
    let root = runtime.data_dir().unwrap().to_string_lossy().into_owned();
    runtime.store.register_head_session_scope(agent, 1).unwrap();
    runtime
        .store
        .record_typed_runner_head_plan_mode(
            &RunnerHeadBinding {
                agent_id: agent.into(),
                runner_module: "runner".into(),
                harness: "opencode".into(),
                native_session: session.into(),
                project_root: root,
                model: json!({}),
                plan: json!({"system_text_items": []}),
                plan_identity: "initial".into(),
                host_started_at_ms: None,
                adopted_at_ms: None,
            },
            false,
            1,
        )
        .unwrap();
}

/// Plexus grants Notion to `agent` while `granted` holds.
fn grant(agent: &str, instance: Option<&str>) -> impl Drop {
    let owner = agent.to_owned();
    let instance = instance.map(str::to_owned);
    use_plugin_fixture(move |request| {
        assert_eq!(request["params"]["agent_id"], owner);
        let state = if instance.is_some() {
            "granted"
        } else {
            "none"
        };
        match request["method"].as_str() {
            Some("plugin_access.list") => Ok(
                json!({"result": {"plugins": [{"package": PACKAGE, "tag": TAG, "state": state}]}}),
            ),
            Some("plugin_access.get") => {
                assert_eq!(request["params"]["package"], PACKAGE);
                Ok(json!({"result": {"state": state, "grant_instance": instance}}))
            }
            _ => panic!("unexpected plugin access request: {request}"),
        }
    })
}

struct TestChange {
    event: PluginAccessChange,
    stream_seq: u64,
}

fn change(
    agent: &str,
    titled: bool,
    state: PluginAccessState,
    instance: &str,
    stream_seq: u64,
) -> TestChange {
    let (with_title, bare) = super::notices::sample_bodies();
    let body: Value = serde_json::from_slice(if titled { with_title } else { bare }).unwrap();
    let event = PluginAccessChange {
        agent_id: agent.into(),
        package: PACKAGE.into(),
        state,
        grant_instance: Some(instance.into()),
        cause: Some(match state {
            PluginAccessState::Granted => PluginAccessCause::Granted,
            PluginAccessState::None => PluginAccessCause::Revoked,
        }),
        title: body["title"].as_str().map(str::to_owned),
        summary: body["summary"].as_str().map(str::to_owned),
        request: None,
        message_id: format!("fixture-message-{stream_seq}"),
    };
    TestChange { event, stream_seq }
}

fn tools_changed(agent: &str, instance: &str, stream_seq: u64) -> TestChange {
    let mut offer = change(
        agent,
        false,
        PluginAccessState::Granted,
        instance,
        stream_seq,
    );
    offer.event.cause = Some(PluginAccessCause::ToolsChanged);
    offer
}

fn reopened_runtime(root: &std::path::Path) -> ManagerRuntime {
    let db = root.join("store.db");
    let desc = prefrontal_core_store::dev_descriptor("plugin-access-reopen", db.to_string_lossy());
    let store = Arc::new(prefrontal_core_store::open_migrated_for_tests(&desc).unwrap());
    ManagerRuntime::new_for_tests(store, root.join("conn.json"), db, root.to_path_buf())
}

/// Each plugin notice pending for `agent`, in insert order, as JSON.
fn notices(runtime: &ManagerRuntime, agent: &str) -> Vec<Value> {
    runtime
        .store
        .inbox_pending_items(&InboxTarget::Head(agent.into()))
        .unwrap()
        .into_iter()
        .filter(|item| item.family == FAMILY)
        .map(|item| serde_json::to_value(&item.notice).unwrap())
        .collect()
}

fn text(notice: &Value) -> &str {
    notice["content"]["text"].as_str().unwrap()
}

fn attention(attention: Attention) -> Value {
    serde_json::to_value(attention).unwrap()
}

#[tokio::test]
async fn a_grant_wakes_the_fonso_with_title_summary_and_guide_id() {
    let (runtime, agent) = runtime(true);
    let _grant = grant(&agent, Some(FIRST));

    runtime
        .notify_plugin_access_changed(
            change(&agent, true, PluginAccessState::Granted, FIRST, 1).event,
        )
        .await
        .unwrap();

    let posted = notices(&runtime, &agent);
    assert_eq!(posted.len(), 1, "{posted:?}");
    for fragment in [
        "is now on for you",
        "Notion workspace",
        "Finds pages in a workspace.",
        GUIDE,
    ] {
        assert!(
            text(&posted[0]).contains(fragment),
            "missing {fragment}: {}",
            posted[0]
        );
    }
    assert_eq!(posted[0]["attention"], attention(Attention::Wake));
    assert!(!text(&posted[0]).contains(FIRST));

    // A repeat of the same grant, even as a new event, posts nothing.
    runtime
        .notify_plugin_access_changed(
            change(&agent, true, PluginAccessState::Granted, FIRST, 2).event,
        )
        .await
        .unwrap();
    assert_eq!(notices(&runtime, &agent).len(), 1);
}

#[tokio::test]
async fn a_revoke_posts_the_off_notice_for_the_next_turn() {
    let (runtime, agent) = runtime(true);
    let _grant = grant(&agent, None);

    runtime
        .notify_plugin_access_changed(change(&agent, true, PluginAccessState::None, FIRST, 1).event)
        .await
        .unwrap();

    let posted = notices(&runtime, &agent);
    assert_eq!(posted.len(), 1, "{posted:?}");
    let off = text(&posted[0]);
    assert!(off.contains("is now off for you."), "{off}");
    assert!(!off.contains("the person turned"), "{off}");
    assert!(off.contains("Notion workspace"), "{off}");
    assert!(!off.contains("Finds pages"), "{off}");
    assert!(!off.contains(GUIDE), "{off}");
    assert_eq!(posted[0]["attention"], attention(Attention::Ride));
}

#[tokio::test]
async fn a_grant_without_title_or_summary_names_the_package() {
    let (runtime, agent) = runtime(true);
    let _grant = grant(&agent, Some(FIRST));

    runtime
        .notify_plugin_access_changed(
            change(&agent, false, PluginAccessState::Granted, FIRST, 1).event,
        )
        .await
        .unwrap();

    let posted = notices(&runtime, &agent);
    assert_eq!(posted.len(), 1, "{posted:?}");
    assert!(text(&posted[0]).contains(PACKAGE), "{}", posted[0]);
    assert!(!text(&posted[0]).contains("summary"), "{}", posted[0]);
}

#[tokio::test]
async fn a_grant_with_tools_but_no_guide_posts_immediately() {
    let (runtime, agent) = runtime(false);
    let _grant = grant(&agent, Some(FIRST));

    runtime
        .notify_plugin_access_changed(
            change(&agent, true, PluginAccessState::Granted, FIRST, 1).event,
        )
        .await
        .unwrap();

    let posted = notices(&runtime, &agent);
    assert_eq!(posted.len(), 1, "{posted:?}");
    assert!(!text(&posted[0]).contains(GUIDE), "{}", posted[0]);
    assert!(!text(&posted[0]).contains("guide"), "{}", posted[0]);
}

#[tokio::test]
async fn waiting_grant_posts_once_when_its_tools_arrive() {
    let (mut runtime, agent) = runtime(true);
    let _grant = grant(&agent, Some(FIRST));
    set_catalog(&mut runtime, Catalog::NoTools);
    runtime
        .notify_plugin_access_changed(
            change(&agent, true, PluginAccessState::Granted, FIRST, 1).event,
        )
        .await
        .unwrap();
    assert!(notices(&runtime, &agent).is_empty());

    runtime
        .notify_plugin_access_changed(tools_changed(&agent, FIRST, 2).event)
        .await
        .unwrap();
    assert!(notices(&runtime, &agent).is_empty());
    assert_eq!(
        runtime
            .store
            .deferred_plugin_notice(&agent, PACKAGE)
            .unwrap()
            .unwrap()
            .grant_instance,
        FIRST
    );

    set_catalog(&mut runtime, Catalog::WithGuide);
    runtime
        .notify_plugin_access_changed(tools_changed(&agent, FIRST, 3).event)
        .await
        .unwrap();
    let posted = notices(&runtime, &agent);
    assert_eq!(posted.len(), 1);
    assert_eq!(text(&posted[0]), concat!(
        "Notion workspace is now on for you: the person turned it on.",
        "\nWhat it does: Finds pages in a workspace.",
        "\nRead knowhow(id=\"tool-plugin-cortexkit-notion-v1\") before using it, then call its tools from a code program.",
        "\nTell the person it's ready and ask what they'd like done with it."
    ));
    assert_eq!(posted[0]["attention"], attention(Attention::Wake));
    assert!(runtime
        .store
        .deferred_plugin_notice(&agent, PACKAGE)
        .unwrap()
        .is_none());

    runtime
        .notify_plugin_access_changed(tools_changed(&agent, FIRST, 4).event)
        .await
        .unwrap();
    assert_eq!(notices(&runtime, &agent), posted);
}

#[tokio::test]
async fn waiting_grant_survives_runtime_restart() {
    let scratch = prefrontal_test_support::ScratchDir::new("plugin-access-wait-reopen");
    let (mut first, agent) = configure_runtime(reopened_runtime(scratch.path()), true);
    let _grant = grant(&agent, Some(FIRST));
    set_catalog(&mut first, Catalog::NoTools);
    first
        .notify_plugin_access_changed(
            change(&agent, true, PluginAccessState::Granted, FIRST, 1).event,
        )
        .await
        .unwrap();
    assert!(notices(&first, &agent).is_empty());
    drop(first);

    let mut second = reopened_runtime(scratch.path());
    set_catalog(&mut second, Catalog::WithGuide);
    second
        .notify_plugin_access_changed(tools_changed(&agent, FIRST, 2).event)
        .await
        .unwrap();
    let posted = notices(&second, &agent);
    assert_eq!(posted.len(), 1);
    assert!(text(&posted[0]).contains(GUIDE));
    assert!(second
        .store
        .deferred_plugin_notice(&agent, PACKAGE)
        .unwrap()
        .is_none());
    second
        .notify_plugin_access_changed(tools_changed(&agent, FIRST, 3).event)
        .await
        .unwrap();
    assert_eq!(notices(&second, &agent), posted);
}

#[tokio::test]
async fn tools_changed_without_a_waiting_grant_posts_nothing() {
    let (runtime, agent) = runtime(true);
    let _grant = grant(&agent, Some(FIRST));
    runtime
        .notify_plugin_access_changed(tools_changed(&agent, FIRST, 1).event)
        .await
        .unwrap();
    assert!(notices(&runtime, &agent).is_empty());
    assert!(runtime
        .store
        .deferred_plugin_notice(&agent, PACKAGE)
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn revoking_a_waiting_grant_is_silent_even_on_redelivery() {
    let (mut runtime, agent) = runtime(true);
    set_catalog(&mut runtime, Catalog::NoTools);
    {
        let _grant = grant(&agent, Some(FIRST));
        runtime
            .notify_plugin_access_changed(
                change(&agent, true, PluginAccessState::Granted, FIRST, 1).event,
            )
            .await
            .unwrap();
    }
    {
        let _revoked = grant(&agent, None);
        for _ in 0..2 {
            runtime
                .notify_plugin_access_changed(
                    change(&agent, true, PluginAccessState::None, FIRST, 2).event,
                )
                .await
                .unwrap();
            assert!(notices(&runtime, &agent).is_empty());
        }
    }
    let record = runtime
        .store
        .deferred_plugin_notice(&agent, PACKAGE)
        .unwrap()
        .unwrap();
    assert!(record.cancelled);
    assert_eq!(record.grant_instance, FIRST);
    set_catalog(&mut runtime, Catalog::WithGuide);
    let _fixture =
        use_plugin_fixture(|request| panic!("a cancelled grant must not read Plexus: {request}"));
    runtime
        .notify_plugin_access_changed(tools_changed(&agent, FIRST, 3).event)
        .await
        .unwrap();
    assert!(notices(&runtime, &agent).is_empty());
}

#[tokio::test]
async fn a_new_grant_replaces_the_wait_and_only_its_tools_count() {
    let (mut runtime, agent) = runtime(true);
    set_catalog(&mut runtime, Catalog::NoTools);
    for (instance, seq) in [(FIRST, 1), (SECOND, 2)] {
        let _grant = grant(&agent, Some(instance));
        runtime
            .notify_plugin_access_changed(
                change(&agent, true, PluginAccessState::Granted, instance, seq).event,
            )
            .await
            .unwrap();
    }
    let record = runtime
        .store
        .deferred_plugin_notice(&agent, PACKAGE)
        .unwrap()
        .unwrap();
    assert_eq!(record.grant_instance, SECOND);
    assert!(!record.cancelled);
    set_catalog(&mut runtime, Catalog::WithGuide);
    {
        let _fixture = use_plugin_fixture(|request| {
            panic!("an old tool change must not read Plexus: {request}")
        });
        runtime
            .notify_plugin_access_changed(tools_changed(&agent, FIRST, 3).event)
            .await
            .unwrap();
        assert!(notices(&runtime, &agent).is_empty());
    }
    let _grant = grant(&agent, Some(SECOND));
    runtime
        .notify_plugin_access_changed(tools_changed(&agent, SECOND, 4).event)
        .await
        .unwrap();
    assert_eq!(notices(&runtime, &agent).len(), 1);
}

#[tokio::test]
async fn failing_to_read_the_catalog_retries_without_posting_or_deferring() {
    let (mut runtime, agent) = runtime(true);
    let _grant = grant(&agent, Some(FIRST));
    set_catalog(&mut runtime, Catalog::Malformed);
    let outcome = runtime
        .notify_plugin_access_changed(
            change(&agent, true, PluginAccessState::Granted, FIRST, 1).event,
        )
        .await;
    assert!(
        matches!(outcome, Err(ReadFailure::Retry(reason)) if reason.contains("no tools array"))
    );
    assert!(notices(&runtime, &agent).is_empty());
    assert!(runtime
        .store
        .deferred_plugin_notice(&agent, PACKAGE)
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn pre_cutover_events_only_invalidate_configuration() {
    let (runtime, agent) = runtime(true);
    let _fixture =
        use_plugin_fixture(|request| panic!("a historical event must not read Plexus: {request}"));
    let start = super::generation(&agent);
    for (index, state) in [PluginAccessState::Granted, PluginAccessState::None]
        .into_iter()
        .enumerate()
    {
        let mut event = change(&agent, true, state, FIRST, index as u64 + 1).event;
        event.grant_instance = None;
        event.cause = None;
        runtime.notify_plugin_access_changed(event).await.unwrap();
    }
    assert_eq!(super::generation(&agent), start + 2);

    assert!(notices(&runtime, &agent).is_empty());
}

#[derive(Debug, PartialEq, Eq)]
enum Settlement {
    Ack(usize),
    Nak(Duration),
    Term,
}

#[derive(Deserialize)]
struct Publication {
    subject: String,
    headers: BTreeMap<String, Vec<String>>,
    payload: Vec<u8>,
}

impl Publication {
    fn single_header(&self, name: &str) -> Option<&str> {
        match self.headers.get(name)?.as_slice() {
            [only] => Some(only),
            _ => None,
        }
    }
}

struct Delivery<'a> {
    manager: &'a ManagerRuntime,
    publication: &'a Publication,
    simulated_id: &'a str,
    lose_ack: bool,
    settlement: Option<Settlement>,
}

#[async_trait::async_trait]
impl StreamCursor for Delivery<'_> {
    async fn next(&mut self) -> BusResult<Option<StreamDelivery>> {
        unreachable!("consume takes the current delivery")
    }

    async fn ack(&mut self) -> BusResult<()> {
        let agent = self.publication.single_header("agent").unwrap();
        assert!(self
            .settlement
            .replace(Settlement::Ack(notices(self.manager, agent).len()))
            .is_none());
        if self.lose_ack {
            return Err(BusError::unavailable("fixture lost the ack"));
        }
        Ok(())
    }

    async fn nak(&mut self, delay: Duration) -> BusResult<()> {
        assert!(self.settlement.replace(Settlement::Nak(delay)).is_none());
        Ok(())
    }

    async fn term(&mut self, _: Option<&str>) -> BusResult<()> {
        assert!(self.settlement.replace(Settlement::Term).is_none());
        Ok(())
    }

    async fn in_progress(&mut self) -> BusResult<()> {
        unreachable!("the dispatcher settles within its read bound")
    }
}

impl EventCursor for Delivery<'_> {
    fn payload(&self) -> Option<&[u8]> {
        Some(&self.publication.payload)
    }

    fn single_header(&self, name: &str) -> Option<&str> {
        if name == "Nats-Msg-Id" {
            Some(self.simulated_id)
        } else {
            self.publication.single_header(name)
        }
    }
}

async fn deliver(
    runtime: &Arc<ManagerRuntime>,
    change: TestChange,
    count: u64,
    lose_ack: bool,
) -> Settlement {
    let TestChange { event, stream_seq } = change;
    let mut payload: Value = serde_json::from_slice(super::notices::sample_bodies().0).unwrap();
    payload["agent_id"] = json!(event.agent_id);
    payload["state"] = json!(match event.state {
        PluginAccessState::Granted => "granted",
        PluginAccessState::None => "none",
    });
    payload["grant_instance"] = json!(event.grant_instance.unwrap());
    payload["cause"] = json!(match event.cause.unwrap() {
        PluginAccessCause::Granted => "granted",
        PluginAccessCause::Revoked => "revoked",
        PluginAccessCause::ToolsChanged => "tools_changed",
        PluginAccessCause::AccessAdded => "access_added",
        PluginAccessCause::AccessDeclined => "access_declined",
    });
    let publication = publication(&event.agent_id, &event.package, &payload);
    replay(
        runtime,
        &publication,
        &event.message_id,
        stream_seq,
        count,
        lose_ack,
    )
    .await
}

fn publication(agent: &str, package: &str, body: &Value) -> Publication {
    let payload = prefrontal_core_store::bus_outbox::canonical_body_bytes(body).unwrap();
    let digest = ContentDigest::of_bytes(&payload);
    Publication {
        subject: "ck.box_example.event.plexus.plugin_access_changed.v1".into(),
        headers: BTreeMap::from([
            ("agent".into(), vec![agent.into()]),
            ("package".into(), vec![package.into()]),
            ("Ck-Content-Digest".into(), vec![digest.to_string()]),
        ]),
        payload,
    }
}

async fn replay(
    runtime: &Arc<ManagerRuntime>,
    publication: &Publication,
    simulated_id: &str,
    stream_seq: u64,
    count: u64,
    lose_ack: bool,
) -> Settlement {
    let account = AccountNames::derive("box_example").unwrap();
    let mut cursor = Delivery {
        manager: runtime,
        publication,
        simulated_id,
        lose_ack,
        settlement: None,
    };
    let delivery = StreamDelivery {
        stream_seq,
        delivery_count: count,
        message: Message {
            subject: publication.subject.clone(),
            id: simulated_id.into(),
            digest: publication
                .single_header("Ck-Content-Digest")
                .unwrap()
                .parse()
                .unwrap(),
            headers: Default::default(),
        },
    };
    let readers = Readers {
        handler: runtime.clone(),
        cadence: Arc::default(),
    };
    let result = consume(&mut cursor, &delivery, &account, &readers)
        .await
        .expect("routed Plexus event");
    assert_eq!(result.is_err(), lose_ack);
    cursor.settlement.unwrap()
}

fn pinned<T: serde::de::DeserializeOwned>(name: &str, bytes: &[u8]) -> T {
    const SUMS: &str = include_str!("../../../../test-vectors/plugin-access-changed-v1/SHA256SUMS");
    let expected = format!("{}  {name}", ContentDigest::of_bytes(bytes));
    assert!(SUMS.lines().any(|line| line == expected), "{name} changed");
    serde_json::from_slice(bytes).unwrap()
}

#[tokio::test]
async fn recorded_grants_revokes_and_offer_changes_replay_through_the_reader() {
    #[derive(Deserialize)]
    struct Step {
        step: String,
        publication: Option<Publication>,
        get: Value,
    }

    let steps: Vec<Step> = pinned(
        "grant-instances.json",
        include_bytes!("../../../../test-vectors/plugin-access-changed-v1/grant-instances.json"),
    );
    let offer: Publication = pinned(
        "offer-change-publish.json",
        include_bytes!(
            "../../../../test-vectors/plugin-access-changed-v1/offer-change-publish.json"
        ),
    );
    let mut runtime = (*crate::manager_runtime::tests::runtime()).clone();
    set_catalog(&mut runtime, Catalog::WithGuide);
    let agent = steps[0]
        .publication
        .as_ref()
        .unwrap()
        .single_header("agent")
        .unwrap();
    runtime
        .store
        .seed_board_boot_agent_for_tests(agent, "ses_recorded_access", AgentRole::Head)
        .unwrap();
    bind_head(&runtime, agent, "ses_recorded_access");
    let runtime = Arc::new(runtime);
    let mut previous = None;
    let mut published = Vec::new();
    assert_eq!(steps.len(), 6);
    for (index, (step, (label, items))) in steps
        .iter()
        .zip([
            ("grant", 1),
            ("reread", 1),
            ("revoke", 2),
            ("regrant", 3),
            ("revoke_module_grant", 4),
            ("restore_after_module_revoke", 5),
        ])
        .enumerate()
    {
        assert_eq!(step.step, label);
        let publication = if let Some(publication) = &step.publication {
            previous = Some(publication);
            publication
        } else {
            // A reread was not a publication. Simulate a repeated publication
            // of that grant with a distinct ID and the original payload.
            assert_eq!(label, "reread");
            assert_eq!(step.get, steps[index - 1].get);
            previous.unwrap()
        };
        assert_eq!(
            publication.single_header("Nats-Msg-Id"),
            Some("<message-id>")
        );
        let reply = step.get.clone();
        let request_agent = agent.to_owned();
        let _get = use_plugin_fixture(move |request| {
            assert_eq!(request["params"]["agent_id"], request_agent);
            match request["method"].as_str() {
                Some("plugin_access.get") => {
                    assert_eq!(request["params"]["package"], PACKAGE);
                    Ok(reply.clone())
                }
                Some("plugin_access.list") => Ok(json!({"result": {"plugins": [{
                    "package": PACKAGE, "tag": TAG, "state": "granted"
                }]}})),
                _ => panic!("unexpected plugin access request: {request}"),
            }
        });
        let sequence = index as u64 + 1;
        let id = format!("broker-fixture-{label}");
        assert_eq!(
            replay(
                &runtime,
                publication,
                &id,
                sequence,
                1,
                label == "restore_after_module_revoke"
            )
            .await,
            Settlement::Ack(items),
            "{label}"
        );
        published.push((publication, id, sequence));
    }
    let _get = use_plugin_fixture(|request| {
        panic!("a duplicate or tool-offer change must not read Plexus: {request}")
    });
    for (publication, id, sequence) in published.into_iter().rev() {
        assert_eq!(
            replay(&runtime, publication, &id, sequence, 2, false).await,
            Settlement::Ack(5)
        );
    }
    let before = super::generation(agent);
    assert_eq!(offer.single_header("Nats-Msg-Id"), Some("<message-id>"));
    assert_eq!(
        replay(&runtime, &offer, "broker-fixture-offer-change", 7, 1, false).await,
        Settlement::Ack(5)
    );
    assert!(super::generation(agent) > before);
    let notices = notices(&runtime, agent);
    let expected = [
        Attention::Wake,
        Attention::Ride,
        Attention::Wake,
        Attention::Ride,
        Attention::Wake,
    ];
    assert_eq!(
        notices
            .iter()
            .map(|notice| notice["attention"].clone())
            .collect::<Vec<_>>(),
        expected.map(attention)
    );
}

#[tokio::test]
async fn grant_redelivery_after_ack_loss_and_store_reopen_is_not_reposted_after_off_on() {
    use PluginAccessState::{Granted, None};
    let scratch = prefrontal_test_support::ScratchDir::new("plugin-access-reopen");
    let root = scratch.path();
    let (first, agent) = configure_runtime(reopened_runtime(root), false);
    let first = Arc::new(first);
    let agent = agent.as_str();
    {
        let _grant = grant(agent, Some(FIRST));
        assert_eq!(
            deliver(&first, change(agent, true, Granted, FIRST, 1), 1, true).await,
            Settlement::Ack(1)
        );
    }
    drop(first);
    let mut second = reopened_runtime(root);
    set_catalog(&mut second, Catalog::WithoutGuide);
    let second = Arc::new(second);
    {
        let _fixture =
            use_plugin_fixture(|request| panic!("a duplicate must not read Plexus: {request}"));
        assert_eq!(
            deliver(&second, change(agent, true, Granted, FIRST, 1), 2, false).await,
            Settlement::Ack(1)
        );
    }
    {
        let _grant = grant(agent, std::option::Option::None);
        assert_eq!(
            deliver(&second, change(agent, true, None, FIRST, 2), 1, true).await,
            Settlement::Ack(2)
        );
    }
    {
        let _grant = grant(agent, Some(SECOND));
        assert_eq!(
            deliver(&second, change(agent, true, Granted, SECOND, 3), 1, false).await,
            Settlement::Ack(3)
        );
        assert_eq!(
            deliver(&second, change(agent, true, Granted, FIRST, 1), 2, false).await,
            Settlement::Ack(3)
        );
        assert_eq!(
            deliver(&second, change(agent, true, None, FIRST, 2), 2, false).await,
            Settlement::Ack(3)
        );
    }
}

#[tokio::test]
async fn plugin_access_get_refuses_a_mismatched_state_or_grant_instance() {
    let (runtime, agent) = runtime(false);
    let runtime = Arc::new(runtime);
    {
        let _grant = grant(&agent, Some(SECOND));
        assert_eq!(
            deliver(
                &runtime,
                change(&agent, true, PluginAccessState::Granted, FIRST, 1),
                1,
                false
            )
            .await,
            Settlement::Ack(0)
        );
        assert_eq!(
            deliver(
                &runtime,
                change(&agent, true, PluginAccessState::None, FIRST, 2),
                1,
                false
            )
            .await,
            Settlement::Ack(0)
        );
    }
    let _grant = grant(&agent, None);
    assert_eq!(
        deliver(
            &runtime,
            change(&agent, true, PluginAccessState::Granted, FIRST, 3),
            1,
            false
        )
        .await,
        Settlement::Ack(0)
    );
}

#[tokio::test]
async fn tools_changed_only_invalidates_and_a_regrant_after_a_missed_revoke_still_wakes() {
    let (runtime, agent) = runtime(false);
    let runtime = Arc::new(runtime);
    let state = PluginAccessState::Granted;
    {
        let _grant = grant(&agent, Some(FIRST));
        assert_eq!(
            deliver(&runtime, change(&agent, true, state, FIRST, 1), 1, false).await,
            Settlement::Ack(1)
        );
    }
    {
        let _grant = grant(&agent, Some(SECOND));
        assert_eq!(
            deliver(&runtime, change(&agent, true, state, SECOND, 3), 1, false).await,
            Settlement::Ack(2)
        );
    }
    {
        let _fixture =
            use_plugin_fixture(|request| panic!("tools_changed must not read Plexus: {request}"));
        let start = super::generation(&agent);
        let mut event = change(&agent, true, state, "rotated-instance", 4);
        event.event.cause = Some(PluginAccessCause::ToolsChanged);
        assert_eq!(deliver(&runtime, event, 1, false).await, Settlement::Ack(2));
        assert!(super::generation(&agent) > start);
    }
    // Rotating the instance as part of a tool change did not announce another grant.
    // A later withdrawal of that instance still needs an off notice.
    let _grant = grant(&agent, None);
    assert_eq!(
        deliver(
            &runtime,
            change(&agent, true, PluginAccessState::None, FIRST, 2),
            2,
            false
        )
        .await,
        Settlement::Ack(2)
    );
    assert_eq!(
        deliver(
            &runtime,
            change(&agent, true, PluginAccessState::None, "rotated-instance", 5),
            1,
            false
        )
        .await,
        Settlement::Ack(3)
    );
}

#[tokio::test]
async fn fresh_transitions_survive_stream_resets_and_reordered_publications() {
    use PluginAccessState::{Granted, None};
    let (runtime, agent) = runtime(false);
    let runtime = Arc::new(runtime);
    let agent = agent.as_str();
    {
        let _grant = grant(agent, Some(FIRST));
        assert_eq!(
            deliver(&runtime, change(agent, true, Granted, FIRST, 800), 1, false).await,
            Settlement::Ack(1)
        );
    }
    {
        // A newly bound stream can have a lower sequence than the inbox history.
        let _grant = grant(agent, Some(SECOND));
        assert_eq!(
            deliver(&runtime, change(agent, true, Granted, SECOND, 10), 1, false).await,
            Settlement::Ack(2)
        );
    }
    {
        let _get = use_plugin_fixture(|request| {
            panic!("a superseded revoke must not read Plexus: {request}")
        });
        assert_eq!(
            deliver(&runtime, change(agent, true, None, FIRST, 11), 1, false).await,
            Settlement::Ack(2)
        );
    }
    let rotated = "fixture-rotated-instance";
    {
        // The latest announcement was for a different instance, but this
        // withdrawal can be a rotation and Plexus confirms access is off.
        let _grant = grant(agent, std::option::Option::None);
        assert_eq!(
            deliver(&runtime, change(agent, true, None, rotated, 1), 1, false).await,
            Settlement::Ack(3)
        );
    }
    {
        let third = "fixture-third-grant";
        let _grant = grant(agent, Some(third));
        assert_eq!(
            deliver(&runtime, change(agent, true, Granted, third, 2), 1, false).await,
            Settlement::Ack(4)
        );
    }
    let _get = use_plugin_fixture(|request| {
        panic!("an already recorded transition must not read Plexus: {request}")
    });
    // Both publications have different message IDs from the originals.
    assert_eq!(
        deliver(&runtime, change(agent, true, None, rotated, 3), 1, false).await,
        Settlement::Ack(4)
    );
    assert_eq!(
        deliver(&runtime, change(agent, true, Granted, FIRST, 4), 1, false).await,
        Settlement::Ack(4)
    );
}

#[tokio::test]
async fn transient_plugin_access_reads_and_inserts_retry_twice_then_term() {
    let (runtime, agent) = runtime(false);
    let runtime = Arc::new(runtime);
    let db = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
    for read_fails in [true, false] {
        let _fixture = use_plugin_fixture(move |request| {
            assert_eq!(request["method"], "plugin_access.get");
            if read_fails {
                Err("fixture get unavailable".into())
            } else {
                Ok(json!({"result": {"state": "none"}}))
            }
        });
        if !read_fails {
            db.execute_batch(
                "CREATE TRIGGER plugin_notice_unavailable BEFORE INSERT ON inbox_item
                WHEN NEW.family = 'plugin_access_notice'
                BEGIN SELECT RAISE(FAIL, 'fixture insert unavailable'); END;",
            )
            .unwrap();
        }
        for (i, expected) in [
            Settlement::Nak(RETRY_DELAY),
            Settlement::Nak(RETRY_DELAY),
            Settlement::Term,
        ]
        .into_iter()
        .enumerate()
        {
            let event = change(&agent, true, PluginAccessState::None, FIRST, 1);
            assert_eq!(
                deliver(&runtime, event, i as u64 + 1, false).await,
                expected
            );
        }
        assert!(notices(&runtime, &agent).is_empty());
    }
}
