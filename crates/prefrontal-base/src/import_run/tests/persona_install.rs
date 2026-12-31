use prefrontal_core_store::import_run::ImportFailure;

use super::*;

const PERSONA: &str = "@cortexkit/hire-persona";

/// The catalog's half of a creation: it reviews the persona until a creation
/// has installed it, and from then on answers that it's there.
#[derive(Default)]
pub(super) struct CatalogFake {
    installed: AtomicBool,
    prepared: AtomicUsize,
    pub(super) offline_once: AtomicBool,
    /// How many reviews, or else creations, a module still refuses.
    pub(super) refused_reviews: AtomicUsize,
    pub(super) refused_creations: AtomicUsize,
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
        Self::refuse(&self.refused_reviews)?;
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

    pub(super) fn refuse_creation(&self) -> Result<(), RelayFailure> {
        Self::refuse(&self.refused_creations)
    }

    fn refuse(left: &AtomicUsize) -> Result<(), RelayFailure> {
        match left.try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1)) {
            Ok(_) => Err(RelayFailure::Refused(ErrorBody::new(
                "consumer_refused",
                "A module refused to install this persona's packages.",
            ))),
            Err(_) => Ok(()),
        }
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
        "This Fonso's persona couldn't be installed, so nothing was created for this chat yet. Use Try again. If it stops here once more, check the internet connection."
    );
    retry_row(
        &fixture.store,
        RUN,
        "head0",
        None,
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

#[tokio::test(start_paused = true)]
async fn an_install_refused_beside_another_one_is_repeated_without_the_person() {
    // (refused reviews, refused creations)
    for (reviews, creations) in [(1, 0), (0, 1), (1, 2)] {
        let fixture = Fixture::new(|_| None, None);
        let catalog = &fixture.relay.catalog;
        catalog.refused_reviews.store(reviews, Ordering::SeqCst);
        catalog.refused_creations.store(creations, Ordering::SeqCst);
        fixture.start(vec![picks_the_persona(&fixture, 0)]);
        fixture.driver().run(RUN).await.unwrap();
        let head = find_row(&fixture.run(), "head0").clone();
        assert_eq!(head.state, ImportRowState::Done);
        assert_eq!(head.attempt as usize, reviews + creations);
        let sends = fixture.relay.sends.lock().unwrap();
        let keys: std::collections::HashSet<_> = sends
            .iter()
            .map(|(_, body)| body["request_key"].as_str().unwrap())
            .collect();
        assert_eq!(sends.len(), reviews + 2 * (creations + 1));
        assert_eq!(keys.len(), sends.len());
    }

    let fixture = Fixture::new(|_| None, None);
    let refused = &fixture.relay.catalog.refused_reviews;
    refused.store(9, Ordering::SeqCst);
    fixture.start(vec![picks_the_persona(&fixture, 0)]);
    fixture.driver().run(RUN).await.unwrap();
    let failure = find_row(&fixture.run(), "head0").failure.clone().unwrap();
    assert_eq!(failure.code, "persona_install_failed");
    assert!(failure.retryable);
    assert_eq!(refused.load(Ordering::SeqCst), 5);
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

#[test]
fn only_an_unanswered_install_names_the_internet_connection() {
    let message = |reason: Option<&str>| {
        let stopped = ImportFailure {
            code: "persona_install_failed".into(),
            message: "stored by an older version".into(),
            detail: reason.map_or(Value::Null, |reason| json!({ "reason": reason })),
            retryable: true,
            failed_call: Some("agent.create".into()),
            retry_keeps_attempt: false,
        };
        let (message, retryable) = failure_view(&stopped);
        assert!(retryable, "{reason:?}");
        message.to_owned()
    };
    for reason in [None, Some("hire_catalog_prepare_pending")] {
        assert!(
            message(reason).contains("internet connection"),
            "{reason:?}"
        );
    }
    for (reason, says) in [
        ("publisher_trust_required", "haven't confirmed yet"),
        ("publisher_not_trusted", "haven't confirmed yet"),
        ("hire_catalog_pick_required", "choose options"),
        ("consumer_refused", "A part of CortexKit refused"),
    ] {
        let message = message(Some(reason));
        assert!(message.contains(says), "{message}");
        assert!(message.contains("Catalog page"), "{message}");
        assert!(!message.contains("internet"), "{message}");
    }
}
