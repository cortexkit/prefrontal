use super::{declares_group, FlowScopeDirectory, ManagerRuntime, RunnerHeadPort, OP_ROLE_DESCRIBE};
use crate::clock::now_ms;
use crate::llm_runner_consumer::AGENT_ASLEEP;
use cortexkit_role_llm_runner::{
    capabilities, ops,
    session_hold::{SessionHoldReply, SessionHoldRequest},
};
use prefrontal_core_store::{
    runner_head::RunnerHeadBinding,
    runner_head_session_hold::{Chat, Evidence},
};
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    path::Path,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};

const CALL_WAIT: Duration = Duration::from_secs(8);
/// Entorhinal asks again after this answer.
const CHAT_CHANGED: &str = "the Fonso's chat changed while its move began";

#[derive(Default)]
pub(crate) struct Holds {
    locks: Mutex<HashMap<String, Weak<AsyncMutex<()>>>>,
}

impl Holds {
    async fn acquire(&self, agent: &str) -> OwnedMutexGuard<()> {
        let lock = {
            let mut locks = self.locks.lock().unwrap_or_else(|error| error.into_inner());
            locks.retain(|_, entry| entry.strong_count() > 0);
            locks.get(agent).and_then(Weak::upgrade).unwrap_or_else(|| {
                let lock = Arc::new(AsyncMutex::new(()));
                locks.insert(agent.to_owned(), Arc::downgrade(&lock));
                lock
            })
        };
        lock.lock_owned().await
    }
}

impl ManagerRuntime {
    pub(crate) fn sets_session_holds(&self) -> bool {
        can_set_holds(
            env!("CARGO_PKG_VERSION"),
            self.store.first_runner_hold_upgrade(),
        )
    }

    pub(super) async fn wake_session_hold_before_send(&self, agent: &str) -> Result<(), String> {
        if !self
            .store
            .runner_head_person_sleep(agent, now_ms())
            .map_err(text)?
        {
            self.reconcile_session_hold(agent).await?;
        }
        Ok(())
    }

    pub(crate) async fn reconcile_session_hold(&self, agent: &str) -> Result<(), String> {
        self.reconcile_live_hold(agent, false).await
    }

    pub(super) async fn lift_session_hold_for_move(&self, agent: &str) -> Result<(), String> {
        self.reconcile_live_hold(agent, true).await
    }

    async fn reconcile_live_hold(&self, agent: &str, for_move: bool) -> Result<(), String> {
        let _lock = self.session_holds.acquire(agent).await;
        let Some(wanted) = self.store.runner_head_wanted_hold(agent).map_err(text)? else {
            return if for_move {
                Err(CHAT_CHANGED.into())
            } else {
                Ok(())
            };
        };
        if for_move && !wanted.moving_from_here {
            return Err(CHAT_CHANGED.into());
        }
        let chat = &wanted.chat;
        let on = wanted.on_at(now_ms());
        if on && !self.sets_session_holds() {
            return Ok(());
        }
        let evidence = self.store.runner_head_hold_evidence(chat).map_err(text)?;
        if matches_wanted(&evidence, on) {
            return Ok(());
        }
        let scope = self
            .store
            .resolve_head_scope(&chat.session)
            .map_err(|error| error.message())?;
        if scope.agent_id != chat.agent_id || scope.harness != chat.harness {
            return Err("the head's session scope changed".into());
        }
        let port = tokio::time::timeout(
            CALL_WAIT,
            self.runner_head_port_for_scope(
                scope,
                &chat.harness,
                Path::new(&chat.project_root),
                &chat.runner,
                true,
            ),
        )
        .await
        .map_err(text)?
        .map_err(|error| error.message)?;

        if !supports_hold(&port).await? {
            if let Some((_, rev)) = evidence.confirmed {
                let unconfirmed = Evidence {
                    confirmed: None,
                    sent_rev: Some(rev.max(evidence.sent_rev.unwrap_or(0))),
                };
                self.store
                    .record_runner_head_hold(chat, &unconfirmed)
                    .map_err(text)?;
            }
            return Ok(());
        }
        // Scope and describe can take time. Re-read the person's sleep claim
        // and the outgoing move freeze before writing to the runner.
        let wanted = self
            .store
            .runner_head_wanted_hold(agent)
            .map_err(text)?
            .filter(|wanted| wanted.chat == *chat && (!for_move || wanted.moving_from_here));
        let Some(wanted) = wanted else {
            return if for_move {
                Err(CHAT_CHANGED.into())
            } else {
                Ok(())
            };
        };
        let on = wanted.on_at(now_ms());
        if on && !self.sets_session_holds() {
            return Ok(());
        }
        reconcile(&port, on, evidence, |evidence| {
            self.store
                .record_runner_head_hold(chat, evidence)
                .map_err(text)?
                .then_some(())
                .ok_or_else(|| "the head's chat changed".into())
        })
        .await
    }

    pub(super) async fn hold_staged_chat(
        &self,
        binding: &RunnerHeadBinding,
        port: &dyn RunnerHeadPort,
    ) {
        let agent = binding.agent_id.as_str();
        let chat = Chat::from(binding);
        let set_hold = async {
            let _lock = self.session_holds.acquire(agent).await;
            let evidence = self
                .store
                .staged_runner_head_hold_evidence(&chat)
                .map_err(text)?;
            let on = self
                .store
                .runner_head_person_sleep(agent, now_ms())
                .map_err(text)?;
            if (on && !self.sets_session_holds()) || (!on && evidence.is_none()) {
                return Ok(());
            }
            if supports_hold(port).await? {
                let on = self
                    .store
                    .runner_head_person_sleep(agent, now_ms())
                    .map_err(text)?;
                if on && !self.sets_session_holds() {
                    return Ok(());
                }
                reconcile(port, on, evidence.unwrap_or_default(), |evidence| {
                    self.store
                        .record_staged_runner_head_hold(&chat, evidence)
                        .map_err(text)?
                        .then_some(())
                        .ok_or_else(|| "the staged chat changed".into())
                })
                .await?;
            }
            Ok::<_, String>(())
        };
        match tokio::time::timeout(Duration::from_secs(3), set_hold).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                tracing::debug!(agent, %error, "Could not set Sleep on the staged chat")
            }
            Err(error) => {
                tracing::debug!(agent, %error, "Timed out setting Sleep on the staged chat")
            }
        }
    }
}

fn can_set_holds(
    running: &str,
    first_upgrade: Result<Option<String>, prefrontal_core_store::CoreStoreError>,
) -> bool {
    use semver::Version;
    match first_upgrade {
        Ok(None) => true,
        Ok(Some(prior)) => Version::parse(running)
            .and_then(|current| Version::parse(&prior).map(|prior| current.cmp_precedence(&prior)))
            .is_ok_and(|order| order.is_gt()),
        Err(_) => false,
    }
}

/// The highest revision that a hold can have on the wire (runner contract §9.34): 2^53 - 1, which
/// every JSON reader takes exactly.
const MAX_HOLD_REV: u64 = (1 << 53) - 1;

fn text(error: impl std::fmt::Display) -> String {
    error.to_string()
}

pub(super) fn matches_wanted(evidence: &Evidence, on: bool) -> bool {
    evidence.confirmed.is_some_and(|(confirmed, rev)| {
        confirmed == on && evidence.sent_rev.is_none_or(|sent| sent <= rev)
    })
}

async fn request(port: &dyn RunnerHeadPort, op: &str, params: Value) -> Result<Value, String> {
    tokio::time::timeout(CALL_WAIT, port.call(op, params))
        .await
        .map_err(text)?
        .map_err(|error| format!("{}: {}", error.code, error.message))
}

async fn supports_hold(port: &dyn RunnerHeadPort) -> Result<bool, String> {
    let describe = request(port, OP_ROLE_DESCRIBE, json!({})).await?;
    Ok(declares_group(&describe, capabilities::SESSION_HOLD))
}

async fn call_hold(port: &dyn RunnerHeadPort, on: bool, rev: u64) -> Result<(bool, u64), String> {
    let params = serde_json::to_value(SessionHoldRequest::new(on, rev).with_reason(AGENT_ASLEEP))
        .map_err(text)?;
    let reply: SessionHoldReply =
        serde_json::from_value(request(port, ops::SESSION_HOLD, params).await?).map_err(text)?;
    Ok((reply.state.on, reply.state.rev))
}

async fn reconcile(
    port: &dyn RunnerHeadPort,
    on: bool,
    mut evidence: Evidence,
    save: impl Fn(&Evidence) -> Result<(), String>,
) -> Result<(), String> {
    if evidence.confirmed.is_none() || evidence.sent_rev.is_some() {
        let actual = call_hold(port, on, 0).await?;
        if evidence.sent_rev.is_some_and(|sent| sent <= actual.1) {
            evidence.sent_rev = None;
        }
        evidence.confirmed = Some(actual);
        save(&evidence)?;
    }
    if matches_wanted(&evidence, on) {
        return Ok(());
    }
    // Only an "off" may carry the highest revision, so that every hold can be lifted.
    let highest = if on { MAX_HOLD_REV - 1 } else { MAX_HOLD_REV };
    let after = |prior: u64| {
        prior
            .checked_add(1)
            .filter(|rev| *rev <= highest)
            .ok_or_else(|| "the runner's hold revision cannot advance".to_owned())
    };
    let confirmed_rev = evidence.confirmed.map_or(0, |(_, rev)| rev);
    let mut rev =
        (now_ms().max(0) as u64).max(after(confirmed_rev.max(evidence.sent_rev.unwrap_or(0)))?);
    for attempt in 0..2 {
        evidence.sent_rev = Some(rev);
        save(&evidence)?;
        let (actual, actual_rev) = call_hold(port, on, rev).await?;
        if actual_rev < rev {
            return Err("the runner's hold reply predates the request".into());
        }
        evidence.confirmed = Some((actual, actual_rev));
        evidence.sent_rev = None;
        save(&evidence)?;
        if actual == on {
            return Ok(());
        }
        if attempt == 0 {
            rev = after(actual_rev)?;
        }
    }
    Err("the runner still confirms a different hold state".into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core_store::{dev_descriptor, AlfonsoCoreStore, ScratchDir};
    use subc_protocol::ErrorBody;

    #[test]
    fn session_hold_upgrade_gate_survives_real_store_opens() {
        let dir = ScratchDir::new("session-hold-upgrade");
        let descriptor = dev_descriptor(
            "session-hold-upgrade",
            dir.join("store.db").to_string_lossy(),
        );
        let open = |version| {
            AlfonsoCoreStore::open_cut_release_for_program(&descriptor, Some(version)).unwrap()
        };
        let may_set = |store: &AlfonsoCoreStore, version| {
            can_set_holds(version, store.first_runner_hold_upgrade())
        };
        let store = open("0.1.2");
        assert!(
            may_set(&store, "0.1.2"),
            "fresh store has no rollback predecessor"
        );
        assert_eq!(store.first_runner_hold_upgrade().unwrap(), None);
        drop(store);

        let store = open("0.1.3");
        assert!(
            may_set(&store, "0.1.3"),
            "0.1.2 already applied the hold schema"
        );
        store
            .with_board_write_for_test(|conn| {
                conn.execute_batch(
                    "DROP TRIGGER runner_head_session_hold_forget_replaced_chat;
             DROP TRIGGER runner_head_session_hold_forget_aborted_switch;
             DROP TABLE runner_head_session_hold;
             DELETE FROM cortexkit_schema_version WHERE namespace='runner_head_session_hold';",
                )
            })
            .unwrap();
        drop(store);

        let store = open("0.1.3");
        assert!(
            !may_set(&store, "0.1.3"),
            "the previous build cannot lift holds"
        );
        assert_eq!(
            store.first_runner_hold_upgrade().unwrap().as_deref(),
            Some("0.1.3")
        );
        drop(store);
        let store = open("0.1.3+rebuild");
        assert!(
            !may_set(&store, "0.1.3+rebuild"),
            "another build of the same version is not a new predecessor"
        );
        drop(store);

        let store = open("0.1.4");
        assert!(
            may_set(&store, "0.1.4"),
            "the immediate predecessor can lift holds"
        );
        store.with_board_write_for_test(|conn| conn.execute(
            "UPDATE module_config SET value_json='null' WHERE key='runner_head_session_hold.first_upgrade_program_version'",
            [],
        )).unwrap();
        drop(store);
        let store = open("0.1.4");
        assert!(
            !may_set(&store, "0.1.4"),
            "an unreadable marker must fail closed"
        );
    }

    struct Runner(Mutex<(bool, u64)>);

    #[async_trait::async_trait]
    impl RunnerHeadPort for Runner {
        async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
            assert_eq!(method, ops::SESSION_HOLD);
            let mut state = self.0.lock().unwrap();
            let rev = params["rev"].as_u64().unwrap();
            if rev > state.1 {
                *state = (params["on"].as_bool().unwrap(), rev);
            }
            Ok(json!({"on": state.0, "rev": state.1, "waiting": 0}))
        }
    }

    #[tokio::test]
    async fn the_highest_revision_is_left_for_lifting_a_hold() {
        let runner = Runner(Mutex::new((false, MAX_HOLD_REV - 2)));
        let set = |on| reconcile(&runner, on, Evidence::default(), |_| Ok(()));
        set(true).await.unwrap();
        set(false).await.unwrap();
        assert_eq!(*runner.0.lock().unwrap(), (false, MAX_HOLD_REV));
        // Nothing is left, and a lower number would never be taken.
        assert!(set(true).await.unwrap_err().contains("cannot advance"));
        assert_eq!(*runner.0.lock().unwrap(), (false, MAX_HOLD_REV));
    }

    /// What Third-Party Harnesses describes with its new rules on, and before them.
    #[tokio::test]
    async fn a_harness_that_names_the_hold_is_asked_for_it() {
        struct Described(Value);
        #[async_trait::async_trait]
        impl RunnerHeadPort for Described {
            async fn call(&self, method: &str, _: Value) -> Result<Value, ErrorBody> {
                assert_eq!(method, OP_ROLE_DESCRIBE);
                Ok(self.0.clone())
            }
        }
        for (recorded, named) in [
            (include_str!("../../../../test-vectors/thalamus-new-rules-describe-v1/antigravity.json"), true),
            (include_str!("../../../../test-vectors/thalamus-new-rules-describe-v1/claude-code.json"), true),
            (include_str!("../../../../test-vectors/thalamus-new-rules-describe-v1/opencode2.json"), true),
            (include_str!("../../../../test-vectors/thalamus-new-rules-describe-v1/pi.json"), true),
            (include_str!("../../../../test-vectors/thalamus-sealed-history-describe-v5.5/with-sealed-history.json"), false),
        ] {
            let describe: Value = serde_json::from_str(recorded).unwrap();
            cortexkit_role_llm_runner::describe::check_describe(&describe).unwrap();
            assert_eq!(supports_hold(&Described(describe)).await, Ok(named));
        }
    }
}
