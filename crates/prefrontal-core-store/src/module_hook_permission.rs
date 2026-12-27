//! What the person allowed modules that aren't CortexKit's own to do with
//! chats, and the hold on a Fonso that needs such a module without a yes.
//!
//! Lists are stored as the JSON text of a manifest's `hooks` list. Whoever
//! writes one gives it a single spelling, so equal lists are equal text.

use rusqlite::{params, OptionalExtension, Row, Transaction, TransactionBehavior};
use serde_json::Value;

use crate::user_notice::{
    own::{
        ChatModuleGone, ChatModuleGoneNeeded, FonsoWaitsForModule, ModuleGoneHow, Names, OwnNotice,
        Thing,
    },
    system::{close_condition, fonso, reconcile_conn, SystemNoticePrefix},
};
use crate::{AlfonsoCoreStore, CoreStoreError};

pub(crate) const NAMESPACE: &str = "module_hook_permission";

/// How long the answer about a module that is no longer installed is kept.
pub const GONE_RETENTION_MS: i64 = 30 * 24 * 60 * 60 * 1_000;

/// One answer of the person: the list it is about, and when it was given.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HookAnswer {
    pub hooks: String,
    pub at_ms: i64,
    /// The card it was given on, when it was given on one.
    pub card_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenHookCard {
    pub card_id: String,
    pub hooks: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ModuleHookPermission {
    pub module_id: String,
    pub allowed: Option<HookAnswer>,
    pub declined: Option<HookAnswer>,
    /// The list of a yes that the person took back.
    pub removed_hooks: Option<String>,
    pub card: Option<OpenHookCard>,
    pub gone_since_ms: Option<i64>,
}

fn answer(row: &Row<'_>, first: usize) -> rusqlite::Result<Option<HookAnswer>> {
    let Some(hooks) = row.get(first)? else {
        return Ok(None);
    };
    Ok(Some(HookAnswer {
        hooks,
        at_ms: row.get(first + 1)?,
        card_id: row.get(first + 2)?,
    }))
}

fn permission(row: &Row<'_>) -> rusqlite::Result<ModuleHookPermission> {
    let card_id: Option<String> = row.get(8)?;
    Ok(ModuleHookPermission {
        module_id: row.get(0)?,
        allowed: answer(row, 1)?,
        declined: answer(row, 4)?,
        removed_hooks: row.get(7)?,
        card: match card_id {
            Some(card_id) => Some(OpenHookCard {
                card_id,
                hooks: row.get(9)?,
            }),
            None => None,
        },
        gone_since_ms: row.get(10)?,
    })
}

const COLUMNS: &str = "module_id,allowed_hooks,allowed_at_ms,allowed_card_id,\
    declined_hooks,declined_at_ms,declined_card_id,removed_hooks,card_id,card_hooks,gone_since_ms";

impl AlfonsoCoreStore {
    pub fn module_hook_permissions(&self) -> Result<Vec<ModuleHookPermission>, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare_cached(&format!(
                "SELECT {COLUMNS} FROM module_hook_permission ORDER BY module_id"
            ))?
            .query_map([], permission)?
            .collect()
        })
    }

    pub fn module_hook_permission(
        &self,
        module: &str,
    ) -> Result<Option<ModuleHookPermission>, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                &format!("SELECT {COLUMNS} FROM module_hook_permission WHERE module_id=?1"),
                [module],
                permission,
            )
            .optional()
        })
    }

    /// Remember the open card of a module and what it asks for. An answer to
    /// the card before it isn't used from here on.
    pub fn save_module_hook_card(
        &self,
        module: &str,
        card_id: &str,
        hooks: &str,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "INSERT INTO module_hook_permission(module_id,card_id,card_hooks) VALUES (?1,?2,?3)
                 ON CONFLICT(module_id) DO UPDATE SET card_id=excluded.card_id,card_hooks=excluded.card_hooks",
                params![module, card_id, hooks],
            )?;
            Ok(())
        })
    }

    /// Forget a card that is closed without an answer that counts.
    pub fn close_module_hook_card(
        &self,
        module: &str,
        card_id: &str,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE module_hook_permission SET card_id=NULL,card_hooks=NULL
                 WHERE module_id=?1 AND card_id=?2",
                params![module, card_id],
            )
            .map(|changed| changed > 0)
        })
    }

    /// Use the person's answer to the open card. The card and the answer change
    /// in one write, so an answer that is read again, or an answer to a card
    /// that isn't the open one any more, does nothing. Answers whether it did.
    pub fn answer_module_hook_card(
        &self,
        module: &str,
        card_id: &str,
        allow: bool,
        at_ms: i64,
    ) -> Result<bool, CoreStoreError> {
        let update = if allow {
            "UPDATE module_hook_permission SET allowed_hooks=card_hooks,allowed_at_ms=?3,
                 allowed_card_id=card_id,removed_hooks=NULL,card_id=NULL,card_hooks=NULL
             WHERE module_id=?1 AND card_id=?2"
        } else {
            "UPDATE module_hook_permission SET declined_hooks=card_hooks,declined_at_ms=?3,
                 declined_card_id=card_id,card_id=NULL,card_hooks=NULL
             WHERE module_id=?1 AND card_id=?2"
        };
        self.with_conn(|conn| {
            conn.execute(update, params![module, card_id, at_ms])
                .map(|changed| changed > 0)
        })
    }

    /// Take a yes away. The person has decided about the module, so what it was
    /// allowed and what its manifest asks for now, `manifest`, count as
    /// declined: neither brings a card.
    pub fn remove_module_hook_yes(
        &self,
        module: &str,
        manifest: Option<&str>,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE module_hook_permission SET
                     declined_hooks=COALESCE(?2,allowed_hooks),declined_at_ms=?3,declined_card_id=NULL,
                     removed_hooks=allowed_hooks,
                     allowed_hooks=NULL,allowed_at_ms=NULL,allowed_card_id=NULL
                 WHERE module_id=?1 AND allowed_hooks IS NOT NULL",
                params![module, manifest, now],
            )
            .map(|changed| changed > 0)
        })
    }

    /// Take a no away, so that the module may be asked about again.
    pub fn remove_module_hook_no(&self, module: &str) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE module_hook_permission SET
                     declined_hooks=NULL,declined_at_ms=NULL,declined_card_id=NULL,removed_hooks=NULL
                 WHERE module_id=?1 AND declined_hooks IS NOT NULL",
                [module],
            )
            .map(|changed| changed > 0)
        })
    }

    /// Note which modules are installed. The answer about a module that has
    /// been away for [`GONE_RETENTION_MS`] is forgotten.
    pub fn note_installed_hook_modules(
        &self,
        installed: &[String],
        now: i64,
    ) -> Result<(), CoreStoreError> {
        let installed = Value::from(installed).to_string();
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            tx.execute(
                "UPDATE module_hook_permission SET gone_since_ms=
                     CASE WHEN gone_since_ms IS NULL THEN ?2 END
                 WHERE (gone_since_ms IS NULL)
                     = (module_id NOT IN (SELECT value FROM json_each(?1)))",
                params![installed, now],
            )?;
            tx.execute(
                "DELETE FROM module_hook_permission WHERE gone_since_ms<=?1",
                [now.saturating_sub(GONE_RETENTION_MS)],
            )?;
            tx.commit()
        })
    }

    /// Hold a Fonso's deliveries because its persona needs a module that the
    /// person hasn't allowed. `detail` says which one and why. A hold that is there
    /// already keeps its notice unless the reason changed.
    pub fn hold_head_for_module(
        &self,
        agent: &str,
        detail: &Value,
        module: Thing,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        let detail = detail.to_string();
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let held: Option<String> = tx
                .query_row(
                    "SELECT module_hold FROM runner_head_delivery_refusals WHERE agent_id=?1",
                    [agent],
                    |row| row.get(0),
                )
                .optional()?
                .flatten();
            if held.as_deref() == Some(&detail) {
                return Ok(false);
            }
            tx.execute(
                "INSERT INTO runner_head_delivery_refusals(agent_id,consecutive_refusals,first_refused_at_ms,host_refused,module_hold)
                 VALUES (?1,0,?2,1,?3) ON CONFLICT(agent_id) DO UPDATE SET
                     host_refused=1,retry_at_ms=NULL,module_hold=excluded.module_hold",
                params![agent, now, detail],
            )?;
            let key = SystemNoticePrefix::HeadDeliveryRefusals.key(agent);
            let notice = FonsoWaitsForModule { fonso: fonso(&tx, agent)?, module };
            close_condition(&tx, &key, now)?;
            reconcile_conn(&tx, &key, Some(agent), true, &notice.content(), now)?;
            tx.commit()?;
            Ok(true)
        })
    }

    /// End that hold, because the Fonso's plan has the module or its persona
    /// no longer needs it.
    pub fn release_head_module_hold(&self, agent: &str, now: i64) -> Result<bool, CoreStoreError> {
        if self.head_module_hold(agent)?.is_none() {
            return Ok(false);
        }
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction_with_behavior(
                conn,
                TransactionBehavior::Immediate,
            )?;
            let released = tx.execute(
                "DELETE FROM runner_head_delivery_refusals WHERE agent_id=?1 AND module_hold IS NOT NULL",
                [agent],
            )? > 0;
            if released {
                tx.execute(
                    "UPDATE user_notice SET resolved_at=?2,
                         state=CASE WHEN state='dismissed' THEN state ELSE 'resolved' END
                     WHERE sender_kind='system' AND key=?1 AND resolved_at IS NULL",
                    params![SystemNoticePrefix::HeadDeliveryRefusals.key(agent), now],
                )?;
            }
            tx.commit_input()?;
            Ok(released)
        })
    }

    /// Tell the person once that a module which they expect in their chats is
    /// gone, or with `None` that this is over. The dependent names are read
    /// only when nobody was told yet.
    pub fn note_module_gone(
        &self,
        module: &str,
        how: Option<ModuleGoneHow>,
        required_by: impl FnOnce() -> Option<Vec<String>>,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        let key = SystemNoticePrefix::ModuleStopped.key(module);
        let open = self
            .get_user_notice_by_key("system", "system", &key)?
            .is_some_and(|row| row.resolved_at.is_none());
        if open == how.is_some() {
            return Ok(());
        }
        let content = how.map(|how| {
            let module = Thing::new(module, module);
            match required_by() {
                Some(names) if names.is_empty() => ChatModuleGone { module, how }.content(),
                names => ChatModuleGoneNeeded {
                    module,
                    how,
                    fonsos: names.map(|names| Names::new(names.iter().take(3), names.len())),
                }
                .content(),
            }
        });
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            if let Some(content) = content {
                reconcile_conn(&tx, &key, None, true, &content, now)?;
            } else {
                close_condition(&tx, &key, now)?;
            }
            tx.commit()
        })
    }

    /// Why a Fonso is held for a module, as [`Self::hold_head_for_module`] saved it.
    pub fn head_module_hold(&self, agent: &str) -> Result<Option<Value>, CoreStoreError> {
        self.with_read(|conn| {
            let held: Option<String> = conn
                .prepare_cached(
                    "SELECT module_hold FROM runner_head_delivery_refusals WHERE agent_id=?1",
                )?
                .query_row([agent], |row| row.get(0))
                .optional()?
                .flatten();
            Ok(held.map(|held| serde_json::from_str(&held).unwrap_or(Value::Null)))
        })
    }
}

#[cfg(test)]
#[path = "module_hook_permission_tests.rs"]
mod tests;
