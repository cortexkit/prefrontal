use super::*;

const PERSONA: &str = "@cortexkit/hire-persona";

/// The catalog's half of a creation: it reviews the persona until a creation
/// has installed it, and from then on answers that it's there.
#[derive(Default)]
pub(super) struct CatalogFake {
    installed: AtomicBool,
    prepared: AtomicUsize,
    pub(super) offline_once: AtomicBool,
}

impl CatalogFake {
    pub(super) async fn prepare(&self, body: &Value) -> Result<Value, RelayFailure> {
        assert_eq!(body["package"], PERSONA);
        assert_eq!(body["review"], "v2");
        if self.offline_once.swap(false, Ordering::SeqCst) {
            return Err(RelayFailure::Refused(ErrorBody::new(
                "registry_transport",
                "private owner text",
            )));
        }
        // Another row could overtake this one here.
        tokio::task::yield_now().await;
        let n = self.prepared.fetch_add(1, Ordering::SeqCst);
        let rows: Vec<Value> = serde_json::from_str(include_str!(
            "../../../../../test-vectors/ento-catalog-review-v2.4/hire-person.json"
        ))
        .unwrap();
        let recorded = rows
            .iter()
            .find(|row| row["case"] == "prepare-person")
            .unwrap();
        let mut review = serde_json::from_str::<Value>(recorded["reply_bytes"].as_str().unwrap())
            .unwrap()["result"]
            .take();
        let agent_id = format!("agent_reserved_{n}");
        if self.installed.load(Ordering::SeqCst) {
            return Ok(json!({"already": true, "agent_id": agent_id,
                "persona": {"name": PERSONA, "version": review["subject"]["version"]}}));
        }
        review["agent_id"] = json!(agent_id);
        Ok(review)
    }

    pub(super) fn install(&self, body: &Value, reply: &mut Value) {
        let Some(install) = body.get("install").filter(|install| !install.is_null()) else {
            return;
        };
        let was_installed = self.installed.swap(true, Ordering::SeqCst);
        assert_eq!(install.get("persona").is_some(), was_installed);
        reply["install"] = json!({"state": "installed", "package": PERSONA, "version": "1.0.0"});
        if !was_installed {
            reply["install"]["generation"] = reply["generation"].clone();
        }
    }
}

fn picks_the_persona(fixture: &Fixture, n: usize) -> FrozenProject {
    let mut project = fixture.project(n, "pi", false);
    project.head.as_mut().unwrap().persona = PERSONA.into();
    project
}

#[tokio::test]
async fn the_first_fonso_installs_the_persona_and_the_others_find_it() {
    let fixture = Fixture::new(|_| None, None);
    fixture.start((0..3).map(|n| picks_the_persona(&fixture, n)).collect());
    fixture.driver().run(RUN).await.unwrap();
    let run = fixture.run();
    assert!(run.rows.iter().all(|row| row.state == ImportRowState::Done));
    let sends = fixture.relay.sends.lock().unwrap();
    let ops: Vec<_> = sends.iter().map(|(op, _)| op.as_str()).collect();
    assert_eq!(ops, ["catalog.hire_prepare", "agent.create"].repeat(3));
    let creates: Vec<_> = sends
        .iter()
        .filter(|(op, _)| op == "agent.create")
        .map(|(_, body)| body)
        .collect();
    assert!(creates[0]["install"]["review_id"].is_string());
    assert!(creates[1..]
        .iter()
        .all(|body| body["install"]["persona"]["name"] == PERSONA));
}

#[tokio::test]
async fn a_failed_install_creates_nothing_and_try_again_repeats_it() {
    let fixture = Fixture::new(|_| None, None);
    fixture
        .relay
        .catalog
        .offline_once
        .store(true, Ordering::SeqCst);
    fixture.start(vec![picks_the_persona(&fixture, 0)]);
    fixture.driver().run(RUN).await.unwrap();
    let head = find_row(&fixture.run(), "head0").clone();
    assert!(head.agent_id.is_none());
    let failure = head.failure.unwrap();
    assert_eq!(failure.code, "persona_install_failed");
    assert!(failure.retryable);
    assert_eq!(
        failure.message,
        "This Fonso's persona couldn't be installed, so nothing was created for this chat yet. Check the internet connection, then use Try again."
    );
    retry_row(
        &fixture.store,
        RUN,
        "head0",
        None,
        None,
        fixture.clock.now_ms(),
    )
    .unwrap()
    .unwrap();
    fixture.driver().run(RUN).await.unwrap();
    let head = find_row(&fixture.run(), "head0").clone();
    assert_eq!(head.state, ImportRowState::Done);
    assert_eq!(head.agent_id.as_deref(), Some("agent_reserved_0"));
}

#[tokio::test]
async fn a_lost_creation_reply_repeats_the_same_install() {
    let fixture = Fixture::new(|_| None, None);
    fixture.relay.lose_create.store(true, Ordering::SeqCst);
    fixture.start(vec![picks_the_persona(&fixture, 0)]);
    fixture.driver().run(RUN).await.unwrap();
    assert_eq!(
        find_row(&fixture.run(), "head0").state,
        ImportRowState::Done
    );
    let sends = fixture.relay.sends.lock().unwrap();
    let ops: Vec<_> = sends.iter().map(|(op, _)| op.as_str()).collect();
    assert_eq!(
        ops,
        ["catalog.hire_prepare", "agent.create", "agent.create"]
    );
    assert_eq!(sends[1].1, sends[2].1);
}
