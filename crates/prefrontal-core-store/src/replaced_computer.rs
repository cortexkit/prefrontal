use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde::{Deserialize, Serialize};

use crate::{AlfonsoCoreStore, CoreStoreError};

pub const CODE: &str = "computer_replaced";
pub const SUMMARY_FAMILY: &str = "computer_replacement_summary";

const SLEEP_MS: i64 = 10 * 60_000;
const FIRST_ANSWER_MS: i64 = 2 * 60_000;

#[derive(Default)]
pub(crate) struct AutomaticWork {
    last_awake: Option<i64>,
    since: i64,
    declared: Option<bool>,
    answered: bool,
}

impl AutomaticWork {
    fn touch(&mut self, now: i64) {
        if let Some(last) = self.last_awake {
            if now.saturating_sub(last) > SLEEP_MS {
                self.since = now;
                self.answered = false;
            }
            self.last_awake = Some(now);
        }
    }

    fn waiting(&self, now: i64) -> Option<i64> {
        let deadline = self.since.saturating_add(FIRST_ANSWER_MS);
        (self.last_awake.is_some()
            && self.declared != Some(false)
            && !self.answered
            && now < deadline)
            .then_some(deadline)
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ReplacementState {
    Replaced,
    Kept,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Replacement {
    pub id: String,
    pub by: Option<String>,
    pub at_ms: i64,
    pub state: ReplacementState,
}

impl Replacement {
    pub fn refusal(&self) -> String {
        format!(
            "This computer was replaced by {}. Its Fonsos work there now.",
            self.by.as_deref().unwrap_or("another one")
        )
    }

    pub fn health_detail(&self) -> String {
        format!(
            "This computer was replaced by {}. Its Fonsos work there now, so nothing starts here.",
            self.by.as_deref().unwrap_or("another one")
        )
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct SeenReplacement {
    #[serde(flatten)]
    pub replacement: Replacement,
    pub seen_at_ms: i64,
}

#[derive(Debug)]
pub struct ReplacementWork {
    pub replacement_id: String,
    pub kind: String,
    pub id: String,
    pub sub_id: String,
    pub agent_id: Option<String>,
}

fn record_running_work(c: &Connection, replacement_id: &str) -> rusqlite::Result<()> {
    c.execute(include_str!("replaced_computer_work.sql"), [replacement_id])?;
    Ok(())
}

pub(crate) fn read(c: &Connection) -> rusqlite::Result<Option<SeenReplacement>> {
    c.query_row(
        "SELECT value_json FROM module_config WHERE key='replaced_computer'",
        [],
        |r| {
            let json: String = r.get(0)?;
            serde_json::from_str(&json).map_err(|error| {
                rusqlite::Error::FromSqlConversionFailure(
                    0,
                    rusqlite::types::Type::Text,
                    Box::new(error),
                )
            })
        },
    )
    .optional()
}

pub(crate) fn active(c: &Connection) -> rusqlite::Result<bool> {
    Ok(read(c)?.is_some_and(|row| row.replacement.state == ReplacementState::Replaced))
}

impl AlfonsoCoreStore {
    pub fn begin_automatic_work_replacement_check(&self, now: i64) {
        *self.automatic_work.lock().unwrap() = AutomaticWork {
            last_awake: Some(now),
            since: now,
            ..AutomaticWork::default()
        };
    }

    pub fn automatic_work_wait_until(&self, now: i64) -> Option<i64> {
        let mut gate = self.automatic_work.lock().unwrap();
        gate.touch(now);
        gate.waiting(now)
    }

    pub fn replacement_capability_observed(
        &self,
        declared: bool,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        let opened = {
            let mut gate = self.automatic_work.lock().unwrap();
            gate.touch(now);
            let was_waiting = gate.waiting(now).is_some();
            gate.declared = Some(declared);
            was_waiting && gate.waiting(now).is_none()
        };
        if opened {
            self.wake_automatic_work()?;
        }
        Ok(())
    }

    pub fn replacement_read_answered(
        &self,
        requested_at: i64,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        let opened = {
            let mut gate = self.automatic_work.lock().unwrap();
            gate.touch(now);
            let was_waiting = gate.waiting(now).is_some();
            if requested_at >= gate.since {
                gate.answered = true;
            }
            was_waiting && gate.waiting(now).is_none()
        };
        if opened {
            self.wake_automatic_work()?;
        }
        Ok(())
    }

    fn wake_automatic_work(&self) -> Result<(), CoreStoreError> {
        use crate::background_pass::PassOwner;
        for owner in [
            PassOwner::Inbox,
            PassOwner::Consult,
            PassOwner::CampaignMaintenance,
        ] {
            self.background_pass_changed(owner)?;
        }
        Ok(())
    }

    pub fn replaced_computer(&self) -> Result<Option<SeenReplacement>, CoreStoreError> {
        self.with_read(read)
    }

    pub fn active_computer_replacement(&self) -> Result<Option<Replacement>, CoreStoreError> {
        Ok(self
            .replaced_computer()?
            .map(|row| row.replacement)
            .filter(|row| row.state == ReplacementState::Replaced))
    }

    pub fn observe_computer_replacement(
        &self,
        replacement: Replacement,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            if let Some(previous) = read(&tx)? {
                let old = previous.replacement;
                let newer = if old.id == replacement.id {
                    old.at_ms == replacement.at_ms && old.by == replacement.by
                        && old.state == ReplacementState::Replaced
                        && replacement.state == ReplacementState::Kept
                } else {
                    replacement.at_ms > old.at_ms
                };
                if !newer {
                    return Ok(false);
                }
                if old.state == ReplacementState::Replaced {
                    record_running_work(&tx, &old.id)?;
                }
            }
            let state = replacement.state;
            if state == ReplacementState::Replaced {
                record_running_work(&tx, &replacement.id)?;
            }
            let json = serde_json::to_string(&SeenReplacement { replacement, seen_at_ms: now })
                .expect("replacement has only JSON primitives");
            tx.execute(
                "INSERT INTO module_config (key, value_json, updated_at) VALUES ('replaced_computer', ?1, ?2)
                 ON CONFLICT(key) DO UPDATE SET value_json=excluded.value_json, updated_at=excluded.updated_at",
                params![json, now],
            )?;
            Self::sync_computer_replacement_claims_tx(&tx, state, now)?;
            tx.commit()?;
            Ok(true)
        })
    }

    /// Validate the stored verdict and hold local Fonsos' inboxes before delivery starts.
    pub fn rehydrate_computer_replacement(&self, now: i64) -> Result<(), CoreStoreError> {
        self.with_conn(|c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            if let Some(row) = read(&tx)? {
                Self::sync_computer_replacement_claims_tx(&tx, row.replacement.state, now)?;
            }
            tx.commit()
        })
    }

    pub fn pending_computer_replacement_work(
        &self,
    ) -> Result<Vec<ReplacementWork>, CoreStoreError> {
        self.with_conn(|c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            if let Some(row) =
                read(&tx)?.filter(|row| row.replacement.state == ReplacementState::Replaced)
            {
                // A request admitted just before the verdict may have been committing.
                record_running_work(&tx, &row.replacement.id)?;
            }
            let work = tx
                .prepare_cached(
                    "SELECT replacement_id,kind,work_id,sub_id,agent_id FROM replaced_computer_work
                 WHERE outcome IS NULL ORDER BY replacement_id,kind,work_id,sub_id",
                )?
                .query_map([], |r| {
                    Ok(ReplacementWork {
                        replacement_id: r.get(0)?,
                        kind: r.get(1)?,
                        id: r.get(2)?,
                        sub_id: r.get(3)?,
                        agent_id: r.get(4)?,
                    })
                })?
                .collect::<rusqlite::Result<_>>()?;
            tx.commit()?;
            Ok(work)
        })
    }

    pub fn finish_computer_replacement_work(
        &self,
        work: &ReplacementWork,
        outcome: &str,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|c| {
            c.execute(
                "UPDATE replaced_computer_work SET outcome=?5
                 WHERE replacement_id=?1 AND kind=?2 AND work_id=?3 AND sub_id=?4 AND outcome IS NULL",
                params![work.replacement_id, work.kind, work.id, work.sub_id, outcome],
            )?;
            Ok(())
        })
    }

    pub fn computer_replacement_sidekick_status(
        &self,
        id: &str,
    ) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|c| {
            c.query_row(
                "SELECT status FROM agent_sidekick_work WHERE request_id=?1",
                [id],
                |r| r.get(0),
            )
            .optional()
        })
    }

    pub fn notify_kept_computer(&self, now: i64) -> Result<(), CoreStoreError> {
        use crate::inbox::{insert_core_notice_tx, CoreNotice, CoreNoticeOutcome, InboxTarget};
        use cortexkit_role_agent_inbox::post::Attention;
        self.with_conn(|c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let Some(row) = read(&tx)?.filter(|row| row.replacement.state == ReplacementState::Kept) else {
                return Ok(());
            };
            let replacement = row.replacement;
            let agents = tx.prepare_cached(
                "SELECT a.agent_id FROM agent a JOIN inbox_move_hold_claim h USING(agent_id)
                 JOIN machine_binding m ON m.machine_id=a.residence_machine_id AND m.binding_kind='local'
                 WHERE h.claim='replaced' AND a.terminal_reason IS NULL AND a.residence_state='live'
                 AND NOT EXISTS(SELECT 1 FROM replaced_computer_work pending
                     WHERE pending.replacement_id=?1 AND pending.agent_id=a.agent_id
                       AND pending.outcome IS NULL)",
            )?.query_map([&replacement.id], |r| r.get::<_, String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
            for agent in agents {
                 if crate::fonso_admission::residence_since(&tx, &agent, row.seen_at_ms)?.is_some() {
                     continue;
                 }
                let entries = tx.prepare_cached(
                    "SELECT kind,display_id,title,outcome FROM replaced_computer_work
                     WHERE replacement_id=?1 AND agent_id=?2 ORDER BY
                     CASE kind WHEN 'worker' THEN 0 WHEN 'review' THEN 1 WHEN 'plan' THEN 2 ELSE 3 END,
                     work_id,sub_id",
                )?.query_map(params![replacement.id, agent], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                if entries.iter().any(|(_, _, _, outcome)| outcome == "cancelled") && !tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM replaced_computer_noticed WHERE replacement_id=?1 AND agent_id=?2)",
                    params![replacement.id, agent], |r| r.get::<_, bool>(0),
                )? {
                  let notice = CoreNotice {
                    family: SUMMARY_FAMILY,
                    idempotency_key: format!("{}:{agent}", replacement.id),
                    text: summary_text(replacement.by.as_deref().unwrap_or("another one"), &entries),
                    read_more: "work(action=\"list\", all=true)".into(),
                    source: serde_json::json!({"replacement_id":replacement.id}),
                    template: None,
                    slots: Default::default(),
                    replace_key: None,
                    attention: Attention::Ride,
                };
                  if matches!(insert_core_notice_tx(&tx, &InboxTarget::Head(agent.clone()), &notice, now)?, CoreNoticeOutcome::Inserted { .. }) {
                      tx.execute("INSERT INTO replaced_computer_noticed VALUES (?1,?2)", params![replacement.id, agent])?;
                  } else {
                      continue;
                  }
                }
                use crate::inbox::{DndLayerKey, MoveHoldOwner};
                Self::inbox_dnd_clear_for_tx(&tx, &DndLayerKey::MoveHold(agent), now, MoveHoldOwner::Replaced)?;
            }
            tx.commit()
        })
    }
}

fn summary_text(by: &str, entries: &[(String, String, String, String)]) -> String {
    use std::fmt::Write;
    let mut text = format!("This computer was replaced by {} for a while, and the user keeps it as a new computer. You stayed here.\n\nCut off meanwhile, and not started again:", serde_json::json!(by));
    let mut worker = None;
    for (kind, id, title, outcome) in entries.iter().take(10) {
        let _ = write!(text, "\n- {kind} {id} {}", serde_json::json!(title));
        if outcome != "cancelled" {
            let _ = write!(text, " ({outcome})");
        } else if kind == "worker" && worker.is_none() {
            worker = Some(id);
        }
    }
    if entries.len() > 10 {
        let _ = write!(
            text,
            "\nand {} more: work(action=\"list\", all=true)",
            entries.len() - 10
        );
    }
    if let Some(id) = worker {
        let _ = write!(text, "\nThe work of a cancelled worker is kept: work(action=\"run\", id={}) goes on with it.", serde_json::json!(id));
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::inbox::{DndLayerKey, MoveHoldOwner};

    #[test]
    fn replaced_computer_sleep_survives_startup_person_wrote_and_restart_clear() {
        let dir = crate::ScratchDir::new("replaced-computer-sleep");
        let descriptor = crate::dev_descriptor(
            "replaced-computer-sleep",
            dir.join("store.db").to_string_lossy(),
        );
        let store = crate::open_migrated_for_tests(&descriptor).unwrap();
        store
            .register_inbox_test_head("first", "broca", "ses_first")
            .unwrap();
        let key = DndLayerKey::MoveHold("first".into());
        store
            .inbox_dnd_set_for(&key, None, 10, MoveHoldOwner::Person)
            .unwrap()
            .unwrap();
        let mut replacement = Replacement {
            id: "10".repeat(16),
            by: Some("Studio".into()),
            at_ms: 20,
            state: ReplacementState::Replaced,
        };
        assert!(store
            .observe_computer_replacement(replacement.clone(), 30)
            .unwrap());
        store
            .register_inbox_test_head("later", "broca", "ses_later")
            .unwrap();
        drop(store);

        let store = crate::open_migrated_for_tests(&descriptor).unwrap();
        store.rehydrate_computer_replacement(40).unwrap();
        assert_eq!(
            store.active_computer_replacement().unwrap(),
            Some(replacement.clone())
        );
        for session in ["ses_first", "ses_later"] {
            let reply = store
                .inbox_person_wrote("broca", "broca", session, 41, 41)
                .unwrap();
            assert!(!reply.woke);
            assert!(reply.held);
        }
        store
            .inbox_dnd_set_for(&key, Some(99), 42, MoveHoldOwner::Restart)
            .unwrap()
            .unwrap();
        let change = store
            .inbox_dnd_clear_for(&key, 43, MoveHoldOwner::Restart)
            .unwrap();
        assert_eq!(
            change
                .held_by
                .iter()
                .map(|claim| claim.claim)
                .collect::<Vec<_>>(),
            [MoveHoldOwner::Person, MoveHoldOwner::Replaced]
        );
        let clear = store
            .inbox_dnd_clear_for(
                &DndLayerKey::MoveHold("later".into()),
                44,
                MoveHoldOwner::Person,
            )
            .unwrap();
        assert_eq!(clear.held_by[0].claim, MoveHoldOwner::Replaced);

        replacement.state = ReplacementState::Kept;
        assert!(store
            .observe_computer_replacement(replacement.clone(), 45)
            .unwrap());
        let reply = store
            .inbox_person_wrote("broca", "broca", "ses_first", 46, 46)
            .unwrap();
        assert!(reply.woke, "the person's Sleep survived the replacement");
        assert!(reply.held, "being kept is not a fresh residence answer");
        replacement.state = ReplacementState::Replaced;
        assert!(!store
            .observe_computer_replacement(replacement.clone(), 47)
            .unwrap());
        replacement.id = "11".repeat(16);
        replacement.at_ms = 25;
        assert!(store
            .observe_computer_replacement(replacement.clone(), 48)
            .unwrap());
        assert_eq!(
            store.active_computer_replacement().unwrap(),
            Some(replacement)
        );
    }

    #[test]
    fn replaced_computer_kept_delivers_one_summary_without_waking() {
        let dir = crate::ScratchDir::new("replaced-computer-summary");
        let descriptor = crate::dev_descriptor(
            "replaced-computer-summary",
            dir.join("store.db").to_string_lossy(),
        );
        let store = crate::open_migrated_for_tests(&descriptor).unwrap();
        store
            .register_inbox_test_head("stayed", "broca", "ses_stayed")
            .unwrap();
        let mut replacement = Replacement {
            id: "10".repeat(16),
            by: Some("Studio".into()),
            at_ms: 10,
            state: ReplacementState::Replaced,
        };
        store
            .observe_computer_replacement(replacement.clone(), 20)
            .unwrap();
        store.with_conn(|c| {
            for index in 0..12 {
                let id = format!("wi_{index:02}");
                c.execute("INSERT INTO replaced_computer_work VALUES (?1,'worker',?2,'','stayed',?2,'Fix the build','cancelled')", params![replacement.id, id])?;
            }
            Ok(())
        }).unwrap();
        let notices = || {
            store
                .with_read(|c| {
                    c.prepare("SELECT attention,notice_json FROM inbox_item WHERE family=?1")?
                        .query_map([SUMMARY_FAMILY], |r| {
                            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
                        })?
                        .collect::<rusqlite::Result<Vec<_>>>()
                })
                .unwrap()
        };
        store.notify_kept_computer(21).unwrap();
        assert!(notices().is_empty());
        replacement.state = ReplacementState::Kept;
        store.observe_computer_replacement(replacement, 22).unwrap();
        store.notify_kept_computer(23).unwrap();
        assert!(notices().is_empty());
        store.with_conn(|c| c.execute(
            "INSERT INTO entorhinal_residence (agent_id,status,holder,epoch,observed_at_ms) VALUES('stayed','held_here','local',1,23)", [],
        )).unwrap();
        store.notify_kept_computer(24).unwrap();
        let notices = notices();
        assert_eq!(notices.len(), 1);
        assert_eq!(notices[0].0, "ride");
        assert_eq!(
            crate::inbox::runner_delivery::group(
                SUMMARY_FAMILY,
                &serde_json::Value::Null,
                cortexkit_role_agent_inbox::post::Attention::Ride
            ),
            Some(crate::inbox::runner_delivery::Group::Quiet),
        );
        assert!(notices[0].1.contains("and 2 more: work"));
        assert!(notices[0]
            .1
            .contains("The work of a cancelled worker is kept"));
        assert!(!notices[0].1.contains("wi_10"));
    }
}
