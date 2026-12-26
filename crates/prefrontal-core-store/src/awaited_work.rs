//! Durable module-owned work. All protocol mutations use the store's serialized writer.

use cortexkit_role_agent_orchestrator::errors::{Code, Refusal};
use cortexkit_role_agent_orchestrator::params::{
    CancelParams, FinishParams, NoticeRecord, OpenParams, Outcome, ProgressParams, SyncParams,
};
use cortexkit_role_agent_orchestrator::replies::{
    Item, ItemReply, ItemState, ListReply, SyncReply,
};
use rusqlite::{
    named_params, params, Connection, OptionalExtension, Row, Transaction, TransactionBehavior,
};

use crate::{AlfonsoCoreStore, CoreStoreError};

pub mod approvals;
pub(crate) mod holds;
mod module_gone;
mod retention;
pub mod sidekick;
pub use module_gone::AwaitedWorkProbe;
pub use retention::{
    AwaitedWorkPrune, LandedWorkerResult, DELIVERED_RETENTION_MS, ITEM_RETENTION_MS,
};

#[cfg(test)]
mod tests;

pub mod delivery;

const OPEN_LIMIT: i64 = 32;
const ITEM_COLUMNS: &str = "work_key, label, state, opened_at_ms, ended_at_ms, card_id";

/// A worker owns work by manager task ID even when it binds to a new session.
/// A head owns work by scope ref.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AwaitedWorkOwner<'a> {
    Head(&'a str),
    Worker(&'a str),
}

impl<'a> AwaitedWorkOwner<'a> {
    fn parts(self) -> (&'static str, &'a str) {
        match self {
            Self::Head(scope_ref) => ("head", scope_ref),
            Self::Worker(task_id) => ("worker", task_id),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct OpenAwaitedWork {
    pub module: String,
    pub label: String,
    pub opened_at_ms: i64,
    pub card_id: Option<String>,
}

/// A wire refusal is not a store failure.
pub type AwaitedWorkWrite<T> = Result<Result<T, Refusal>, CoreStoreError>;

enum OpenScope<'a> {
    Session(Option<&'a str>),
    Run { reference: &'a str, epoch: u64 },
}

impl AlfonsoCoreStore {
    /// Use the scope ref authenticated by the daemon for the route, never one
    /// supplied in the request parameters.
    pub fn open_awaited_work(
        &self,
        module_id: &str,
        scope_ref: Option<&str>,
        request: &OpenParams,
        now: i64,
    ) -> AwaitedWorkWrite<ItemReply> {
        self.open_awaited_work_in_scope(module_id, OpenScope::Session(scope_ref), request, now)
    }

    /// Resolve a daemon-stamped codemode run to the session that invoked it.
    pub fn open_awaited_work_from_run_scope(
        &self,
        module_id: &str,
        scope_ref: &str,
        scope_epoch: u64,
        request: &OpenParams,
        now: i64,
    ) -> AwaitedWorkWrite<ItemReply> {
        self.open_awaited_work_in_scope(
            module_id,
            OpenScope::Run {
                reference: scope_ref,
                epoch: scope_epoch,
            },
            request,
            now,
        )
    }

    fn open_awaited_work_in_scope(
        &self,
        module_id: &str,
        scope: OpenScope<'_>,
        request: &OpenParams,
        now: i64,
    ) -> AwaitedWorkWrite<ItemReply> {
        if let Err(refusal) = request.validate() {
            return Ok(Err(refusal));
        }
        self.awaited_work_transaction(|tx| {
            if !current_instance(tx, module_id, &request.instance)? {
                return Ok(Err(sync_required()));
            }
            let read_scope = |row: &Row<'_>| Ok((row.get(0)?, row.get(1)?, row.get(2)?));
            let scope: Option<(String, String, Option<String>)> = match scope {
                OpenScope::Session(scope_ref) => tx.query_row(
                    "SELECT scope_ref, kind, task_id FROM session_scope WHERE scope_ref = ?1",
                    [scope_ref],
                    read_scope,
                ),
                OpenScope::Run { reference, epoch } => tx.query_row(
                    "SELECT s.scope_ref, s.kind, s.task_id FROM codemode_run_scope r
                     JOIN session_scope s ON s.scope_ref = r.invoking_ref
                        AND s.scope_epoch = r.invoking_epoch
                     WHERE r.scope_ref = ?1 AND r.scope_epoch = ?2
                       AND r.lifecycle = 'running' AND r.expires_at_ms > ?3
                       AND s.removed_at IS NULL
                       AND ((s.kind = 'head' AND s.agent_id = r.agent_id) OR
                            (s.kind = 'worker' AND s.task_id = r.task_id))",
                    params![reference, i64::try_from(epoch).ok(), now],
                    read_scope,
                ),
            }.optional()?;
            let owner = match scope.as_ref() {
                Some((scope_ref, kind, None)) if kind == "head" => {
                    AwaitedWorkOwner::Head(scope_ref)
                }
                Some((_, kind, Some(task_id))) if kind == "worker" => {
                    AwaitedWorkOwner::Worker(task_id)
                }
                _ => {
                    return Ok(Err(Refusal::new(
                        Code::NotOrchestratorSession,
                        "open needs the scope of a session prefrontal runs: an agent's head session or one of its workers. Open the item on the route for that session's scope.",
                    )))
                }
            };
            open_for_owner(tx, module_id, owner, request, now)
        })
    }

    pub fn finish_awaited_work(
        &self,
        module_id: &str,
        request: &FinishParams,
        now: i64,
    ) -> AwaitedWorkWrite<ItemReply> {
        if let Err(refusal) = request.validate() {
            return Ok(Err(refusal));
        }
        let (writer, id) = match notice_record(module_id, request.notice_record.as_ref()) {
            Ok(pointer) => pointer,
            Err(refusal) => return Ok(Err(refusal)),
        };
        let state = match request.outcome {
            Outcome::Done => ItemState::Done,
            Outcome::Failed => ItemState::Failed,
        };
        self.mutate_open_awaited_work(module_id, &request.instance, &request.key, |tx| {
            // The result came after all, so it's delivered even if nobody waited for it any more.
            // Drop staged progress now. The inbox handoff can also replace a
            // progress notice still pending when it admits the result.
            tx.execute(
                "UPDATE awaited_work SET state = ?3, ended_at_ms = ?4, summary = ?5, more = ?6,
                    card_id = NULL,
                    notice_record_writer = ?7, notice_record_id = ?8,
                    progress_text = NULL, progress_notice_record_writer = NULL,
                    progress_notice_record_id = NULL, result_dropped_at_ms = NULL
                 WHERE module_id = ?1 AND work_key = ?2",
                params![
                    module_id,
                    request.key,
                    state.as_str(),
                    now,
                    request.summary,
                    request.more,
                    writer,
                    id
                ],
            )
        })
    }

    pub fn progress_awaited_work(
        &self,
        module_id: &str,
        request: &ProgressParams,
    ) -> AwaitedWorkWrite<ItemReply> {
        if let Err(refusal) = request.validate() {
            return Ok(Err(refusal));
        }
        let (writer, id) = match notice_record(module_id, request.notice_record.as_ref()) {
            Ok(pointer) => pointer,
            Err(refusal) => return Ok(Err(refusal)),
        };
        self.mutate_open_awaited_work(module_id, &request.instance, &request.key, |tx| {
            tx.execute(
                "UPDATE awaited_work SET progress_seq = progress_seq + (progress_text IS NULL),
                    progress_text = ?3, progress_notice_record_writer = ?4,
                    progress_notice_record_id = ?5, card_id = ?6
                 WHERE module_id = ?1 AND work_key = ?2",
                params![
                    module_id,
                    request.key,
                    request.text,
                    writer,
                    id,
                    request.card_id
                ],
            )
        })
    }

    pub fn cancel_awaited_work(
        &self,
        module_id: &str,
        request: &CancelParams,
        now: i64,
    ) -> AwaitedWorkWrite<ItemReply> {
        if let Err(refusal) = request.validate() {
            return Ok(Err(refusal));
        }
        self.mutate_open_awaited_work(module_id, &request.instance, &request.key, |tx| {
            tx.execute(
                "UPDATE awaited_work SET state = 'cancelled', ended_at_ms = ?3, card_id = NULL,
                    progress_text = NULL, progress_notice_record_writer = NULL,
                    progress_notice_record_id = NULL
                 WHERE module_id = ?1 AND work_key = ?2",
                params![module_id, request.key, now],
            )
        })
    }

    pub fn sync_awaited_work(
        &self,
        module_id: &str,
        request: &SyncParams,
        now: i64,
    ) -> AwaitedWorkWrite<SyncReply> {
        if let Err(refusal) = request.validate() {
            return Ok(Err(refusal));
        }
        // One bind handles the full 4,096-key list regardless of SQLite's variable limit.
        let keys = serde_json::json!(request.open).to_string();
        self.awaited_work_transaction(|tx| {
            tx.execute(
                "INSERT INTO awaited_work_instance (module_id, instance, change_seq, last_sync_seq)
                 VALUES (?1, ?2, 1, 1)
                 ON CONFLICT (module_id) DO UPDATE SET instance = excluded.instance,
                    change_seq = change_seq + 1, last_sync_seq = change_seq + 1",
                params![module_id, request.instance],
            )?;
            let mut lost = {
                let mut stmt = tx.prepare(
                    "UPDATE awaited_work SET state = 'lost', ended_at_ms = ?3, summary = ?4,
                        card_id = NULL,
                        progress_text = NULL, progress_notice_record_writer = NULL,
                        progress_notice_record_id = NULL
                     WHERE module_id = ?1 AND state = 'open'
                       AND work_key NOT IN (SELECT value FROM json_each(?2))
                     RETURNING work_key",
                )?;
                let rows = stmt.query_map(
                    params![
                        module_id,
                        keys,
                        now,
                        "The module lost this work: when it synced after a restart, it no longer listed it. No result will come."
                    ],
                    |row| row.get::<_, String>(0),
                )?;
                rows.collect::<rusqlite::Result<Vec<_>>>()?
            };
            lost.sort_unstable();
            let unknown = {
                let mut stmt = tx.prepare(
                    "SELECT listed.value FROM json_each(?2) listed
                     WHERE NOT EXISTS (SELECT 1 FROM awaited_work
                         WHERE module_id = ?1 AND work_key = listed.value AND state = 'open')
                     ORDER BY listed.key",
                )?;
                let rows = stmt.query_map(params![module_id, keys], |row| row.get(0))?;
                rows.collect::<rusqlite::Result<Vec<_>>>()?
            };
            Ok(Ok(SyncReply::new(lost, unknown)))
        })
    }

    pub fn list_awaited_work(&self, module_id: &str) -> Result<ListReply, CoreStoreError> {
        self.with_read(|conn| {
            let mut stmt = conn.prepare_cached(&format!(
                "SELECT {ITEM_COLUMNS} FROM awaited_work
                 WHERE module_id = ?1 AND state = 'open' ORDER BY work_key"
            ))?;
            let rows = stmt.query_map([module_id], read_item)?;
            Ok(ListReply::new(rows.collect::<rusqlite::Result<_>>()?))
        })
    }

    pub fn open_awaited_work_for_owner(
        &self,
        owner: AwaitedWorkOwner<'_>,
    ) -> Result<Vec<OpenAwaitedWork>, CoreStoreError> {
        self.with_read(|conn| open_items(conn, owner))
    }

    fn mutate_open_awaited_work(
        &self,
        module_id: &str,
        instance: &str,
        key: &str,
        mutate: impl FnOnce(&Transaction<'_>) -> rusqlite::Result<usize>,
    ) -> AwaitedWorkWrite<ItemReply> {
        self.awaited_work_transaction(|tx| {
            if !current_instance(tx, module_id, instance)? {
                return Ok(Err(sync_required()));
            }
            let Some(item) = load_item(tx, module_id, key)? else {
                return Ok(Err(Refusal::new(
                    Code::UnknownKey,
                    "No awaited work has this key: your module never opened it, or it ended long enough ago to be removed.",
                )));
            };
            if item.state.is_ended() {
                return Ok(Ok(ItemReply::new(item)));
            }
            mutate(tx)?;
            let item =
                load_item(tx, module_id, key)?.ok_or(rusqlite::Error::QueryReturnedNoRows)?;
            Ok(Ok(ItemReply::new(item)))
        })
    }

    fn awaited_work_transaction<T>(
        &self,
        write: impl FnOnce(&Transaction<'_>) -> rusqlite::Result<Result<T, Refusal>>,
    ) -> AwaitedWorkWrite<T> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction_with_behavior(
                conn,
                TransactionBehavior::Immediate,
            )?;
            let reply = write(&tx)?;
            if reply.is_ok() {
                tx.commit_input()?;
            }
            Ok(reply)
        })
    }
}

fn notice_record<'a>(
    caller: &str,
    pointer: Option<&'a NoticeRecord>,
) -> Result<(Option<&'a str>, Option<&'a str>), Refusal> {
    match pointer {
        Some(pointer) if pointer.writer != caller => Err(Refusal::new(
            Code::InvalidParams,
            "notice_record.writer: must be the route's caller module",
        )
        .with_detail(serde_json::json!({"field":"notice_record.writer"}))),
        Some(pointer) => Ok((Some(&pointer.writer), Some(&pointer.id))),
        None => Ok((None, None)),
    }
}

// A worker stops accepting new work when its task enters `completing` and
// remains closed in `completed` until revived. A pause, error or interrupt
// does not claim completion.
const OWNER_IS_LIVE: &str = "(
    (:kind = 'head' AND EXISTS (SELECT 1 FROM session_scope
        WHERE scope_ref = :owner_id AND kind = 'head' AND removed_at IS NULL))
    OR (:kind = 'worker' AND EXISTS (SELECT 1 FROM manager_task
        WHERE background_task_id = :owner_id AND finalized_at IS NULL
          AND COALESCE(task_state, status_snapshot) NOT IN ('completing', 'completed', 'cancelled')))
)";

fn open_for_owner(
    tx: &Transaction<'_>,
    module_id: &str,
    owner: AwaitedWorkOwner<'_>,
    request: &OpenParams,
    now: i64,
) -> rusqlite::Result<Result<ItemReply, Refusal>> {
    let (kind, id) = owner.parts();
    let item = tx
        .query_row(
            &format!(
                "INSERT INTO awaited_work
                    (module_id, work_key, owner_kind, owner_id, label, state, instance,
                     opened_at_ms, card_id, opened_seq)
                 SELECT ?1, ?2, :kind, :owner_id, ?5, 'open', ?6, ?7, ?8,
                    COALESCE((SELECT change_seq + 1 FROM awaited_work_instance WHERE module_id = ?1), 0)
                 WHERE {OWNER_IS_LIVE} AND (SELECT count(*) FROM awaited_work
                     WHERE owner_kind = ?3 AND owner_id = ?4 AND state = 'open' AND module_id = ?1) < ?9
                 ON CONFLICT (module_id, work_key) DO NOTHING
                 RETURNING {ITEM_COLUMNS}"
            ),
            params![module_id, request.key, kind, id, request.label, request.instance, now, request.card_id, OPEN_LIMIT],
            read_item,
        )
        .optional()?;
    if let Some(item) = item {
        tx.execute(
            "UPDATE awaited_work_instance SET change_seq = change_seq + 1 WHERE module_id = ?1",
            [module_id],
        )?;
        return Ok(Ok(ItemReply::new(item)));
    }

    // Classify a no-op in the same snapshot as the attempted insert. An ended
    // owner takes precedence even when the same key exists or the cap is full.
    let live: bool = tx.query_row(
        &format!("SELECT {OWNER_IS_LIVE}"),
        named_params! {":kind": kind, ":owner_id": id},
        |row| row.get(0),
    )?;
    if !live {
        return Ok(Err(Refusal::new(
            Code::SessionEnded,
            "That session has ended and takes no new awaited work.",
        )));
    }
    let existing = tx
        .query_row(
            &format!(
                "SELECT {ITEM_COLUMNS}, owner_kind = ?3 AND owner_id = ?4
                 FROM awaited_work WHERE module_id = ?1 AND work_key = ?2"
            ),
            params![module_id, request.key, kind, id],
            |row| Ok((read_item(row)?, row.get::<_, bool>(6)?)),
        )
        .optional()?;
    match existing {
        Some((item, true)) if !item.state.is_ended() => Ok(Ok(ItemReply::new(item))),
        Some(_) => Ok(Err(Refusal::new(
            Code::KeyReused,
            "Your module already used this key for other work: an ended item, or an item owned by another session. Use a new key.",
        ))),
        None => Ok(Err(Refusal::new(
            Code::TooManyOpen,
            "Your module already has 32 open items for this session, the limit. Finish or cancel one first.",
        ))),
    }
}

fn current_instance(
    tx: &Transaction<'_>,
    module_id: &str,
    instance: &str,
) -> rusqlite::Result<bool> {
    tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM awaited_work_instance WHERE module_id = ?1 AND instance = ?2)",
        params![module_id, instance],
        |row| row.get(0),
    )
}

fn sync_required() -> Refusal {
    Refusal::new(
        Code::SyncRequired,
        "This instance isn't the one your module last synced. Call awaited_work.sync from this instance first, then retry.",
    )
}

fn load_item(tx: &Transaction<'_>, module_id: &str, key: &str) -> rusqlite::Result<Option<Item>> {
    tx.query_row(
        &format!("SELECT {ITEM_COLUMNS} FROM awaited_work WHERE module_id = ?1 AND work_key = ?2"),
        params![module_id, key],
        read_item,
    )
    .optional()
}

fn open_items(
    conn: &Connection,
    owner: AwaitedWorkOwner<'_>,
) -> rusqlite::Result<Vec<OpenAwaitedWork>> {
    let (kind, id) = owner.parts();
    let mut stmt = conn.prepare_cached(
        "SELECT module_id, label, opened_at_ms, card_id FROM awaited_work
         WHERE owner_kind = ?1 AND owner_id = ?2 AND state = 'open'
         ORDER BY module_id, opened_at_ms, work_key",
    )?;
    let rows = stmt.query_map(params![kind, id], |row| {
        Ok(OpenAwaitedWork {
            module: row.get(0)?,
            label: row.get(1)?,
            opened_at_ms: row.get(2)?,
            card_id: row.get(3)?,
        })
    })?;
    rows.collect()
}

fn read_item(row: &Row<'_>) -> rusqlite::Result<Item> {
    let state = row.get::<_, String>(2)?;
    let mut item = Item::new(
        row.get::<_, String>(0)?,
        row.get::<_, String>(1)?,
        ItemState::from(state.as_str()),
        crate::sql_int::get(row, 3)?,
    );
    item.ended_at_ms = crate::sql_int::get_optional(row, 4)?;
    item.card_id = row.get(5)?;
    Ok(item)
}
