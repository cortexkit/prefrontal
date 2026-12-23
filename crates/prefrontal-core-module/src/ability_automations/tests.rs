use super::*;

use std::{
    collections::{BTreeMap, VecDeque},
    sync::Mutex,
};

use futures_util::poll;
use prefrontal_base::log_capture::LogCapture;
use prefrontal_core_store::agent_registry::{
    AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
};
use prefrontal_core_store::catalog_flow::{Answer, FlowSelection, State};
use prefrontal_core_store::entorhinal_residence::EntorhinalResidence;
use prefrontal_test_support::ScratchDir;
use serde_json::Value;
use subc_protocol::ErrorBody;

const ABILITY: &str = "@example/ability-watch";
const PACKAGE: &str = "@example/flow-watch";

/// A reply in the module's shape, as `the_modules_recorded_lists_are_read`
/// proves on its own recordings.
fn list(complete: bool, agents: &[&str]) -> Reply {
    let items: Vec<_> = agents
        .iter()
        .map(|agent| json!({"agent_id": agent, "ability": ABILITY, "package": PACKAGE}))
        .collect();
    Reply::Bytes(json!({"result": {"complete": complete, "items": items}}))
}

enum Reply {
    Bytes(Value),
    Refused(&'static str),
    Hangs,
    /// Answers when the test says so.
    Held(Arc<Notify>, Value),
}

#[derive(Default)]
struct Provider {
    replies: Mutex<VecDeque<Reply>>,
    calls: Mutex<usize>,
}

impl Provider {
    fn reply(&self, reply: Reply) {
        self.replies.lock().unwrap().push_back(reply);
    }

    fn calls(&self) -> usize {
        *self.calls.lock().unwrap()
    }

    async fn read(&self) -> Result<Vec<u8>, Unknown> {
        *self.calls.lock().unwrap() += 1;
        let reply = self
            .replies
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected read");
        match reply {
            Reply::Bytes(reply) => Ok(reply.to_string().into_bytes()),
            Reply::Refused(code) => Err(CallError::Module(ErrorBody::new(code, "fixture")).into()),
            Reply::Hangs => std::future::pending().await,
            Reply::Held(release, reply) => {
                release.notified().await;
                Ok(reply.to_string().into_bytes())
            }
        }
    }
}

struct Fixture {
    _root: ScratchDir,
    store: AlfonsoCoreStore,
    agent: String,
    provider: Provider,
    wake: Notify,
}

impl Fixture {
    fn new() -> Self {
        let root = ScratchDir::new("ability-automations");
        let store =
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "ability-automations",
                root.path().join("db.sqlite").to_string_lossy(),
            ))
            .unwrap();
        let machine = store.ensure_local_machine_binding().unwrap();
        let agent = store
            .create_agent_row(&CreateAgentRow {
                name: "head".into(),
                tag: "fixture".into(),
                role: AgentRole::Head,
                project_id: Some("project".into()),
                workspace_id: None,
                persona_ref: None,
                residence: AgentResidence {
                    machine_id: machine.machine_id,
                    harness: ResidenceHarness::OpenCode2,
                    address_json: r#"{"session":"ses_fixture"}"#.into(),
                    epoch: 0,
                    state: ResidenceState::Live,
                },
                created_at_ms: 1,
            })
            .unwrap()
            .agent_id;
        store
            .record_entorhinal_residence_with_move_state(
                &EntorhinalResidence {
                    agent_id: agent.clone(),
                    status: "held_here".into(),
                    holder: None,
                    holder_box: None,
                    holder_name: None,
                    epoch: 1,
                    observed_at_ms: 1,
                },
                Some(false),
            )
            .unwrap();
        store
            .reconcile_catalog_selections(Default::default(), 1)
            .unwrap();
        Self {
            _root: root,
            store,
            agent,
            provider: Provider::default(),
            wake: Notify::new(),
        }
    }

    async fn follow(&self) {
        follow_list(&self.store, &self.wake, || self.provider.read()).await;
    }

    fn is_on(&self) -> bool {
        self.store
            .agent_ability_flows(&self.agent)
            .unwrap()
            .contains_key(PACKAGE)
    }

    /// What Automations would be asked to do next, as (package, turn on).
    fn next_send(&self) -> Option<(String, bool)> {
        let send = self
            .store
            .claim_catalog_flow(
                &FlowSelection {
                    agent: &self.agent,
                    inputs: &self.store.catalog_plan_inputs(&self.agent).unwrap(),
                    projection: self.store.catalog_projection_version().1,
                    listed: Some(&[]),
                    fallback_persona: "swe-head",
                },
                &BTreeMap::new(),
            )
            .unwrap()?;
        let answer = if send.ensure {
            Answer::State(State::Ensured, None, None)
        } else {
            Answer::Removed(None)
        };
        assert!(self.store.settle_catalog_flow(&send, answer, 2).unwrap());
        Some((send.package, send.ensure))
    }
}

#[tokio::test(start_paused = true)]
async fn an_unknown_list_leaves_the_stored_list_and_the_automations_alone() {
    let unknown = || {
        [
            ("incomplete", list(false, &[]), RETRY_INITIAL),
            ("refused", Reply::Refused("not_permitted"), RETRY_INITIAL),
            (
                "refused in an ordinary reply",
                Reply::Bytes(json!({"outcome": "ability_grants_unavailable"})),
                RETRY_INITIAL,
            ),
            ("no answer", Reply::Hangs, TIMEOUT + RETRY_INITIAL),
            ("older module", Reply::Refused("unknown_method"), REFRESH),
            (
                "no items",
                Reply::Bytes(json!({"result": {"complete": true}})),
                RETRY_INITIAL,
            ),
            (
                "malformed item",
                Reply::Bytes(json!({"result": {"complete": true, "items": [{"agent_id": "a"}]}})),
                RETRY_INITIAL,
            ),
        ]
    };
    for (name, reply, next) in unknown() {
        let f = Fixture::new();
        f.provider.reply(list(true, &[&f.agent]));
        let mut follower = Box::pin(f.follow());
        assert!(poll!(&mut follower).is_pending());
        assert_eq!(f.next_send(), Some((PACKAGE.into(), true)), "{name}");

        f.provider.reply(reply);
        f.wake.notify_one();
        assert!(poll!(&mut follower).is_pending());
        assert_eq!(f.provider.calls(), 2, "{name}");
        // Let the timeout of a call without an answer pass before the retry.
        if next > RETRY_INITIAL && next < REFRESH {
            tokio::time::advance(TIMEOUT).await;
            assert!(poll!(&mut follower).is_pending());
            tokio::time::advance(RETRY_INITIAL - Duration::from_millis(1)).await;
        } else {
            tokio::time::advance(next - Duration::from_millis(1)).await;
        }
        assert!(poll!(&mut follower).is_pending());
        assert_eq!(f.provider.calls(), 2, "{name}");
        assert!(f.is_on(), "{name}");
        assert_eq!(f.next_send(), None, "{name}");

        // The next complete answer applies, here that the ability is off.
        f.provider.reply(list(true, &[]));
        tokio::time::advance(Duration::from_millis(2)).await;
        assert!(poll!(&mut follower).is_pending());
        assert_eq!(f.provider.calls(), 3, "{name}");
        assert!(!f.is_on(), "{name}");
        assert_eq!(f.next_send(), Some((PACKAGE.into(), false)), "{name}");
    }
}

#[tokio::test(start_paused = true)]
async fn events_during_a_call_lead_to_one_more_call() {
    let f = Fixture::new();
    let release = Arc::new(Notify::new());
    f.provider.reply(Reply::Held(
        release.clone(),
        json!({"result": {"complete": true, "items": []}}),
    ));
    let mut follower = Box::pin(f.follow());
    assert!(poll!(&mut follower).is_pending());
    for _ in 0..3 {
        f.wake.notify_one();
        assert!(poll!(&mut follower).is_pending());
    }
    assert_eq!(f.provider.calls(), 1, "one call at a time");

    f.provider.reply(list(true, &[&f.agent]));
    release.notify_one();
    assert!(poll!(&mut follower).is_pending());
    assert!(poll!(&mut follower).is_pending());
    assert_eq!(f.provider.calls(), 2);
    assert!(f.is_on());

    // Quiet until the hourly read.
    tokio::time::advance(REFRESH - Duration::from_millis(1)).await;
    assert!(poll!(&mut follower).is_pending());
    assert_eq!(f.provider.calls(), 2);
    f.provider.reply(list(true, &[&f.agent]));
    tokio::time::advance(Duration::from_millis(2)).await;
    assert!(poll!(&mut follower).is_pending());
    assert_eq!(f.provider.calls(), 3);
}

#[tokio::test(start_paused = true)]
async fn failures_retry_ever_later_and_log_once_per_reason() {
    let f = Fixture::new();
    let logs = LogCapture::default();
    let _logs = tracing::subscriber::set_default(logs.clone());
    f.provider.reply(Reply::Refused("not_permitted"));
    let mut follower = Box::pin(f.follow());
    assert!(poll!(&mut follower).is_pending());
    let mut wait = RETRY_INITIAL;
    for calls in 1..10 {
        f.provider.reply(Reply::Refused("not_permitted"));
        tokio::time::advance(wait - Duration::from_millis(1)).await;
        assert!(poll!(&mut follower).is_pending());
        assert_eq!(f.provider.calls(), calls);
        tokio::time::advance(Duration::from_millis(2)).await;
        assert!(poll!(&mut follower).is_pending());
        assert_eq!(f.provider.calls(), calls + 1);
        wait = (wait * 2).min(RETRY_MAX);
    }
    assert_eq!(wait, Duration::from_secs(5 * 60));
    let warnings = || {
        logs.entries()
            .iter()
            .filter(|(level, _)| *level == tracing::Level::WARN)
            .count()
    };
    assert_eq!(warnings(), 1);

    f.provider.reply(list(false, &[]));
    f.wake.notify_one();
    assert!(poll!(&mut follower).is_pending());
    assert_eq!(warnings(), 2, "another reason is news");
    f.provider.reply(Reply::Refused("unknown_method"));
    f.wake.notify_one();
    assert!(poll!(&mut follower).is_pending());
    assert_eq!(warnings(), 2, "an older module is not a fault");
}

#[test]
fn the_module_counts_as_back_only_when_it_is_ready_again() {
    let entry = |ready: bool, spawn: u64| {
        let mut entry = CatalogEntry::new(MODULE, vec![], vec![]);
        entry.ready = ready;
        entry.state = Some(CatalogState::Running);
        entry.spawn = Some(spawn);
        entry
    };
    let catalog = |modules| CatalogList {
        generation: 0,
        modules,
        subc_ops: vec![],
    };
    let other = CatalogEntry::new("plexus", vec![], vec![]);
    let mut provider = super::Provider::default();
    for (step, modules, back) in [
        ("first catalog", vec![entry(true, 1)], false),
        ("another module", vec![entry(true, 1), other], false),
        ("gone", vec![], false),
        ("starting", vec![entry(false, 2)], false),
        ("ready again", vec![entry(true, 2)], true),
        ("unchanged", vec![entry(true, 2)], false),
        ("restarted between catalogs", vec![entry(true, 3)], true),
    ] {
        assert_eq!(provider.is_back(&catalog(modules)), back, "{step}");
    }
}

#[tokio::test(start_paused = true)]
async fn the_module_coming_back_leads_to_a_read() {
    let f = Fixture::new();
    f.provider.reply(Reply::Refused("unknown_method"));
    let mut follower = Box::pin(f.follow());
    assert!(poll!(&mut follower).is_pending());
    assert!(!f.is_on());

    let mut newer = CatalogEntry::new(MODULE, vec![], vec![]);
    newer.ready = true;
    let mut provider = super::Provider::default();
    for modules in [vec![], vec![newer]] {
        provider.observe(
            &CatalogList {
                generation: 0,
                modules,
                subc_ops: vec![],
            },
            &f.wake,
        );
    }
    f.provider.reply(list(true, &[&f.agent]));
    assert!(poll!(&mut follower).is_pending());
    assert_eq!(f.provider.calls(), 2);
    assert!(f.is_on());
}

#[test]
fn the_modules_recorded_lists_are_read() {
    macro_rules! recorded {
        ($name:literal) => {
            include_bytes!(concat!(
                "../../../../test-vectors/cerebellum-ability-automations-v1/automations.",
                $name,
                ".json"
            ))
        };
    }
    let request: Value = serde_json::from_slice(recorded!("request")).unwrap();
    assert_eq!(request, json!({"method": METHOD, "params": {}}));

    let read = |reply: &[u8]| complete_list(reply).map_err(|unknown| unknown.reason);
    let listed = read(recorded!("listed.reply")).unwrap();
    let rows: Vec<_> = listed
        .iter()
        .map(|row| (&*row.agent_id, &*row.ability, &*row.package))
        .collect();
    let (ability, package) = (
        "@cortexkit/ability-mail-address",
        "@cortexkit/flow-mail-address",
    );
    assert_eq!(
        rows,
        [
            ("fonso-lin", ability, package),
            ("settings-agent", ability, package),
        ]
    );
    assert_eq!(read(recorded!("none.reply")), Ok(Vec::new()));
    assert_eq!(read(recorded!("incomplete.reply")), Err(Reason::Incomplete));
}
