//! Deletes the instructions, run record and model choice of finished tasks
//! once their chats are gone, and then the briefs of their closed work items.
//! The rows, their titles and the summaries that lists read stay.
//!
//! Only references are cleared here. The orphan sweep deletes an archived text
//! after its grace, unless another task still names it.

use std::sync::LazyLock;
use std::time::Instant;

use rusqlite::{params, Connection, OptionalExtension};

use super::{routing_projection, run_projection, QUIET_WINDOW_MS};
use crate::retention_writer_budget::{apply_prefix, WRITE_BUDGET};
use crate::startup_indexes::{CLOSED_ITEM_BRIEFS, FINISHED_TASK_TEXTS};
use crate::{AlfonsoCoreStore, CoreStoreError};

pub(super) const NEXT_ROOT_SQL: &str = include_str!("expiry/next_root.sql");
pub(super) const PAGE_SQL: &str = include_str!("expiry/page.sql");
pub(super) const DELETABLE_SQL: &str = include_str!("expiry/deletable.sql");
pub(super) const ITEM_PAGE_SQL: &str = include_str!("expiry/item_page.sql");
pub(super) const ITEM_DELETABLE_SQL: &str = include_str!("expiry/item_deletable.sql");

static READ_SQL: LazyLock<String> = LazyLock::new(|| {
    format!(
        "SELECT r.revision,
        CASE WHEN t.substrate_run_archive_sha256 IS NULL THEN t.substrate_run_json END,
        t.routing_json,t.description,t.prompt
     FROM manager_task t CROSS JOIN manager_task_read_revision r USING(background_task_id)
     WHERE t.background_task_id=?1 AND EXISTS({DELETABLE_SQL})"
    )
});

static DELETE_SQL: LazyLock<String> = LazyLock::new(|| {
    format!(
        "UPDATE manager_task SET
        substrate_run_deleted_at=CASE WHEN substrate_run_json IS NOT NULL OR substrate_run_archive_sha256 IS NOT NULL
            THEN ?4 ELSE substrate_run_deleted_at END,
        routing_deleted_at=CASE WHEN routing_json IS NOT NULL OR routing_archive_sha256 IS NOT NULL
            THEN ?4 ELSE routing_deleted_at END,
        initial_prompt_deleted_at=CASE WHEN initial_prompt_json IS NOT NULL OR initial_prompt_archive_sha256 IS NOT NULL
            THEN ?4 ELSE initial_prompt_deleted_at END,
        prompt_deleted_at=CASE WHEN prompt IS NOT NULL THEN ?4 ELSE prompt_deleted_at END,
        description=COALESCE(?8,description),
        substrate_run_scan_json=COALESCE(?5,substrate_run_scan_json),
        routing_scan_json=COALESCE(?6,routing_scan_json),
        substrate_run_json=NULL,substrate_run_archive_sha256=NULL,
        routing_json=NULL,routing_archive_sha256=NULL,
        initial_prompt_json=NULL,initial_prompt_archive_sha256=NULL,prompt=NULL
     WHERE background_task_id=?1
       AND (SELECT revision FROM manager_task_read_revision WHERE background_task_id=?1)=?7
       AND EXISTS({DELETABLE_SQL})"
    )
});

static ITEM_READ_SQL: LazyLock<String> = LazyLock::new(|| {
    format!(
        "SELECT title,description,campaign_id,campaign_revision FROM work_items
         WHERE id=?1 AND EXISTS({ITEM_DELETABLE_SQL})"
    )
});

static ITEM_DELETE_SQL: LazyLock<String> = LazyLock::new(|| {
    format!(
        "UPDATE work_items SET title=COALESCE(?5,title),description=NULL,description_deleted_at=?4
         WHERE id=?1 AND description=?6 AND EXISTS({ITEM_DELETABLE_SQL})"
    )
});

/// Copies of a slice's brief that nothing reads once its campaign is over: the
/// launch request of each attempt and the owner's additions to the brief.
const SLICE_LAUNCHES_SQL: &str = "UPDATE work_dispatch_intent SET launch_payload_json='{}'
    WHERE item_id=?1 AND launch_payload_json<>'{}'";
const SLICE_ADDENDA_SQL: &str = "DELETE FROM work_slice_owner_addendum WHERE item_id=?1";
/// The request that created the campaign's items holds every slice's brief, so
/// it goes with the last one. Its hash still recognises a repeated request.
const MINT_SQL: &str = "UPDATE work_graph_mint SET payload_json='{}'
    WHERE campaign_id=?1 AND revision=?2 AND payload_json<>'{}'
      AND NOT EXISTS(SELECT 1 FROM work_items w INDEXED BY work_items_campaign_role_idx
        WHERE w.campaign_id=?1 AND w.campaign_revision=?2 AND w.campaign_role GLOB 's[0-9]*'
          AND w.campaign_role NOT GLOB '*v' AND w.description IS NOT NULL)";

/// What its owner wrote to a paused worker whose instructions are deleted. A
/// worker that was started again since keeps it until it ends.
const PAUSE_TEXTS_SQL: &str = "SELECT p.background_task_id FROM manager_task_pause p
     CROSS JOIN manager_task t USING(background_task_id)
     WHERE t.finalized_at IS NOT NULL
       AND (t.initial_prompt_deleted_at IS NOT NULL OR t.prompt_deleted_at IS NOT NULL)
       AND (p.resume_prompt IS NOT NULL OR EXISTS(SELECT 1 FROM manager_task_pause_message m
            WHERE m.background_task_id=p.background_task_id))
     LIMIT ?1";

const DAY_MS: i64 = 24 * 60 * 60 * 1000;
/// Tasks one page checks, and the most it deletes the texts of. The writer
/// stops sooner when its time budget is spent.
const PAGE_KEYS: usize = 256;
const PAGE_TASKS: usize = 32;
/// Texts that never moved to the archive are read to keep their summary. One
/// larger text gets a page of its own.
const PAGE_BYTES: usize = 1024 * 1024;

/// What a brief that is about to be deleted belongs to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BriefOf {
    Task,
    WorkItem,
}

/// The title to store with a brief that is deleted, given the stored title and
/// the brief, or `None` when the stored one can stand on its own. Readers
/// derive some titles from the brief, which they can't do afterwards.
pub type TitleFromBrief = fn(BriefOf, Option<&str>, &str) -> Option<String>;

/// The last task or item a page has dealt with, in the order they ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TextCursor {
    ended_at: i64,
    task_id: String,
}

impl TextCursor {
    /// Behind every task and item, so that nothing is found after it.
    pub fn after_all() -> Self {
        Self {
            ended_at: i64::MAX,
            task_id: String::new(),
        }
    }
}

impl Default for TextCursor {
    fn default() -> Self {
        Self {
            ended_at: i64::MIN,
            task_id: String::new(),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct TextPage {
    /// Tasks whose texts this page deleted.
    pub deleted: usize,
    /// Where the next page starts; `None` after the folder's last due task.
    pub next: Option<TextCursor>,
}

struct Due {
    at: TextCursor,
    revision: Vec<u8>,
    run_summary: Option<String>,
    routing_summary: Option<String>,
    title: Option<String>,
}

fn read_due(
    live: &Connection,
    at: &TextCursor,
    due_at: i64,
    quiet_since: i64,
    title: TitleFromBrief,
) -> rusqlite::Result<Option<(Due, usize)>> {
    live.prepare_cached(&READ_SQL)?
        .query_row(params![at.task_id, due_at, quiet_since], |row| {
            let run: Option<String> = row.get(1)?;
            let routing: Option<String> = row.get(2)?;
            let stored_title: Option<String> = row.get(3)?;
            let prompt: Option<String> = row.get(4)?;
            let bytes = [&run, &routing, &prompt]
                .into_iter()
                .flatten()
                .map(String::len)
                .sum();
            Ok((
                Due {
                    at: at.clone(),
                    revision: row.get(0)?,
                    run_summary: run_projection(run.as_deref()),
                    routing_summary: routing_projection(routing.as_deref()),
                    title: prompt
                        .and_then(|prompt| title(BriefOf::Task, stored_title.as_deref(), &prompt)),
                },
                bytes,
            ))
        })
        .optional()
}

struct Prepared {
    due: Vec<Due>,
    next: Option<TextCursor>,
}

fn prepare(
    live: &Connection,
    root: &str,
    after: &TextCursor,
    due_at: i64,
    quiet_since: i64,
    tasks: usize,
    title: TitleFromBrief,
) -> rusqlite::Result<Prepared> {
    let keys = live
        .prepare_cached(PAGE_SQL)?
        .query_map(
            params![
                root,
                due_at,
                after.ended_at,
                after.task_id,
                PAGE_KEYS as i64
            ],
            |row| {
                Ok(TextCursor {
                    ended_at: row.get(0)?,
                    task_id: row.get(1)?,
                })
            },
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut due = Vec::new();
    let mut bytes = 0;
    for (index, key) in keys.iter().enumerate() {
        if let Some((task, size)) = read_due(live, key, due_at, quiet_since, title)? {
            due.push(task);
            bytes += size;
        }
        if index + 1 < keys.len() && (due.len() >= tasks || bytes >= PAGE_BYTES) {
            return Ok(Prepared {
                due,
                next: Some(key.clone()),
            });
        }
    }
    let next = (keys.len() == PAGE_KEYS)
        .then(|| keys.last().cloned())
        .flatten();
    Ok(Prepared { due, next })
}

/// Clears the texts of one task if it is still the row that was read and
/// nothing needs them by now.
fn delete(
    live: &Connection,
    task: &Due,
    due_at: i64,
    quiet_since: i64,
    now: i64,
) -> rusqlite::Result<usize> {
    live.prepare_cached(&DELETE_SQL)?.execute(params![
        task.at.task_id,
        due_at,
        quiet_since,
        now,
        task.run_summary,
        task.routing_summary,
        task.revision,
        task.title
    ])
}

/// Deletes from the front of `due` until the writer's time is spent. Returns
/// how many tasks lost their texts and how many were dealt with.
fn write_page(
    live: &Connection,
    due: &[Due],
    due_at: i64,
    quiet_since: i64,
    now: i64,
) -> rusqlite::Result<(usize, usize)> {
    let deadline = Instant::now() + WRITE_BUDGET;
    let tx = live.unchecked_transaction()?;
    let done = apply_prefix(due, deadline, |task| {
        delete(&tx, task, due_at, quiet_since, now)
    })?;
    tx.commit()?;
    Ok(done)
}

impl AlfonsoCoreStore {
    /// The indexes are built after startup. Without them, finding what is due
    /// would read whole tables.
    pub fn finished_task_texts_ready(&self) -> Result<bool, CoreStoreError> {
        self.with_read(|live| {
            Ok(FINISHED_TASK_TEXTS.present(live)? && CLOSED_ITEM_BRIEFS.present(live)?)
        })
    }

    /// The first folder after `after`, in byte order, whose finished tasks
    /// still have texts; the first of all without `after`. The folder is the
    /// repository of the task's checkout, because the checkout itself may be
    /// gone, or else the folder the task was started in.
    pub fn next_finished_task_root(
        &self,
        after: Option<&str>,
    ) -> Result<Option<String>, CoreStoreError> {
        // No text sorts between a folder and the same folder with a NUL added.
        let from = after.map_or_else(String::new, |root| format!("{root}\0"));
        self.with_read(|live| {
            live.prepare_cached(NEXT_ROOT_SQL)?
                .query_row([from], |row| row.get(0))
                .optional()
        })
    }

    /// Delete the texts of the next few tasks of `root` whose chat, kept for
    /// `keep_days` days after its last activity, is gone at `now`. Takes the
    /// writer only when there is something to delete.
    pub fn delete_finished_task_texts(
        &self,
        root: &str,
        keep_days: u32,
        after: &TextCursor,
        now: i64,
        title: TitleFromBrief,
    ) -> Result<TextPage, CoreStoreError> {
        self.delete_finished_task_texts_page(root, keep_days, after, now, PAGE_TASKS, title)
    }

    pub(super) fn delete_finished_task_texts_page(
        &self,
        root: &str,
        keep_days: u32,
        after: &TextCursor,
        now: i64,
        tasks: usize,
        title: TitleFromBrief,
    ) -> Result<TextPage, CoreStoreError> {
        let due_at = now.saturating_sub(i64::from(keep_days) * DAY_MS);
        let quiet_since = now.saturating_sub(QUIET_WINDOW_MS);
        let Prepared { due, next } =
            self.with_read(|live| prepare(live, root, after, due_at, quiet_since, tasks, title))?;
        if due.is_empty() {
            return Ok(TextPage { deleted: 0, next });
        }
        let (deleted, checked) =
            self.with_conn(|live| write_page(live, &due, due_at, quiet_since, now))?;
        // Out of writer time: the next page starts after the last task handled.
        let next = if checked < due.len() {
            Some(due[checked - 1].at.clone())
        } else {
            next
        };
        Ok(TextPage { deleted, next })
    }

    /// Delete what owners wrote to paused workers whose instructions are gone.
    /// Pauses are few, so one call reads them all. Takes the writer only when
    /// there is something to delete.
    pub fn delete_pause_texts_of_finished_tasks(&self) -> Result<usize, CoreStoreError> {
        let due = self.with_read(|live| {
            live.prepare_cached(PAUSE_TEXTS_SQL)?
                .query_map([PAGE_KEYS as i64], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()
        })?;
        if due.is_empty() {
            return Ok(0);
        }
        self.with_conn(|live| {
            let deadline = Instant::now() + WRITE_BUDGET;
            let tx = live.unchecked_transaction()?;
            let (deleted, _) = apply_prefix(&due, deadline, |id| {
                // The worker may have been started again since the read.
                let ended: bool = tx
                    .prepare_cached(
                        "SELECT finalized_at IS NOT NULL FROM manager_task WHERE background_task_id=?1",
                    )?
                    .query_row([id], |row| row.get(0))
                    .optional()?
                    .unwrap_or(false);
                if !ended {
                    return Ok(0);
                }
                tx.prepare_cached(
                    "DELETE FROM manager_task_pause_message WHERE background_task_id=?1",
                )?
                .execute([id])?;
                tx.prepare_cached(
                    "UPDATE manager_task_pause SET resume_prompt=NULL WHERE background_task_id=?1",
                )?
                .execute([id])
            })?;
            tx.commit()?;
            Ok(deleted)
        })
    }
}

/// A closed item whose brief nothing needs any longer, apart from the days.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClosedItem {
    pub at: TextCursor,
    /// The folder whose settings say how long the brief is kept after the item
    /// closed; `None` when the item's tasks already lost their texts.
    pub root: Option<String>,
}

impl ClosedItem {
    /// Whether the brief goes at `now` when `keep_days` is the number of days
    /// of the item's folder.
    pub fn due(&self, keep_days: u32, now: i64) -> bool {
        self.at.ended_at <= now.saturating_sub(i64::from(keep_days) * DAY_MS)
    }
}

struct DueBrief {
    at: TextCursor,
    closed_by: i64,
    title: Option<String>,
    brief: String,
    mint: Option<(String, i64)>,
}

fn read_brief(
    live: &Connection,
    item: &ClosedItem,
    quiet_since: i64,
    title: TitleFromBrief,
) -> rusqlite::Result<Option<DueBrief>> {
    let closed_by = item.closed_by();
    live.prepare_cached(&ITEM_READ_SQL)?
        .query_row(params![item.at.task_id, closed_by, quiet_since], |row| {
            let stored: String = row.get(0)?;
            let brief: String = row.get(1)?;
            let campaign: Option<String> = row.get(2)?;
            let revision: Option<i64> = row.get(3)?;
            Ok(DueBrief {
                at: item.at.clone(),
                closed_by,
                title: title(BriefOf::WorkItem, Some(&stored), &brief),
                brief,
                mint: campaign.zip(revision),
            })
        })
        .optional()
}

impl ClosedItem {
    /// The latest closing time with which the writer may still delete the brief,
    /// in case the item was opened and closed again after it was read. If the
    /// item's tasks have lost their texts, its closing time doesn't matter.
    fn closed_by(&self) -> i64 {
        if self.root.is_some() {
            self.at.ended_at
        } else {
            i64::MIN
        }
    }
}

fn delete_brief(
    live: &Connection,
    item: &DueBrief,
    quiet_since: i64,
    now: i64,
) -> rusqlite::Result<usize> {
    let id = &item.at.task_id;
    let deleted = live.prepare_cached(&ITEM_DELETE_SQL)?.execute(params![
        id,
        item.closed_by,
        quiet_since,
        now,
        item.title,
        item.brief
    ])?;
    if deleted > 0 {
        if let Some((campaign, revision)) = &item.mint {
            live.prepare_cached(SLICE_LAUNCHES_SQL)?.execute([id])?;
            live.prepare_cached(SLICE_ADDENDA_SQL)?.execute([id])?;
            live.prepare_cached(MINT_SQL)?
                .execute(params![campaign, revision])?;
        }
    }
    Ok(deleted)
}

/// Like `write_page`, for the briefs of closed items.
fn write_briefs(
    live: &Connection,
    due: &[Option<DueBrief>],
    quiet_since: i64,
    now: i64,
) -> rusqlite::Result<(usize, usize)> {
    let deadline = Instant::now() + WRITE_BUDGET;
    let tx = crate::board_generations::transaction(live)?;
    let done = apply_prefix(due, deadline, |item| match item {
        Some(item) => delete_brief(&tx, item, quiet_since, now),
        None => Ok(0),
    })?;
    tx.commit()?;
    Ok(done)
}

impl AlfonsoCoreStore {
    /// The next closed items after `after` whose briefs may go, and where the
    /// next page starts. The caller drops those whose days aren't over.
    pub fn closed_item_briefs(
        &self,
        after: &TextCursor,
        now: i64,
    ) -> Result<(Vec<ClosedItem>, Option<TextCursor>), CoreStoreError> {
        let quiet_since = now.saturating_sub(QUIET_WINDOW_MS);
        self.with_read(|live| {
            let page = live
                .prepare_cached(ITEM_PAGE_SQL)?
                .query_map(
                    params![after.ended_at, after.task_id, PAGE_KEYS as i64],
                    |row| {
                        let decided: bool = row.get(2)?;
                        Ok(ClosedItem {
                            at: TextCursor {
                                ended_at: row.get(0)?,
                                task_id: row.get(1)?,
                            },
                            root: if decided { None } else { Some(row.get(3)?) },
                        })
                    },
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let mut deletable = live.prepare_cached(ITEM_DELETABLE_SQL)?;
            let mut items = Vec::new();
            for (index, item) in page.iter().enumerate() {
                if deletable.exists(params![item.at.task_id, item.closed_by(), quiet_since])? {
                    items.push(item.clone());
                }
                if items.len() >= PAGE_TASKS && index + 1 < page.len() {
                    return Ok((items, Some(item.at.clone())));
                }
            }
            let next = (page.len() == PAGE_KEYS)
                .then(|| page.last().map(|item| item.at.clone()))
                .flatten();
            Ok((items, next))
        })
    }

    /// Delete the briefs of `items` that nothing needs by now, as far as the
    /// writer's time goes. Returns how many were deleted and how many of
    /// `items` were dealt with.
    pub fn delete_closed_item_briefs(
        &self,
        items: &[ClosedItem],
        now: i64,
        title: TitleFromBrief,
    ) -> Result<(usize, usize), CoreStoreError> {
        let quiet_since = now.saturating_sub(QUIET_WINDOW_MS);
        let due = self.with_read(|live| {
            items
                .iter()
                .map(|item| read_brief(live, item, quiet_since, title))
                .collect::<rusqlite::Result<Vec<_>>>()
        })?;
        if due.iter().all(Option::is_none) {
            return Ok((0, items.len()));
        }
        self.with_conn(|live| write_briefs(live, &due, quiet_since, now))
    }
}

#[cfg(test)]
#[path = "tests/expiry.rs"]
mod tests;
