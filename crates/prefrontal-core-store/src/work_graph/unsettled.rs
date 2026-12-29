//! The unsettled-work reads behind the waiting list, `work show`, the projects
//! overview and `work.unsettled`: the terminal-execution list, its SQL, and the
//! per-execution context `work.unsettled` reports.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::{Duration, Instant};

use prefrontal_core::directory_key;
use rusqlite::{params, Connection, OptionalExtension};

use super::{
    err, row_to_unsettled_execution, UnsettledWorkExecution, WorkGraphStoreError,
    UNSETTLED_EXECUTION_PREDICATE,
};
use crate::agent_registry::ResolveSessionAgent;
use crate::change_feed::ChangeFeed;
use crate::AlfonsoCoreStore;

#[cfg(test)]
#[path = "unsettled_tests.rs"]
mod tests;

impl UnsettledWorkExecution {
    /// Whether this execution can be listed on a review page that resumes after
    /// `cursor`, the previous page's last `(terminal_at, background_task_id)`:
    /// it is not finalized yet and sorts after the cursor. A page lists the first
    /// such executions in list order, up to its limit. The waiting list and
    /// `work.unsettled` page with this rule, and
    /// `AlfonsoCoreStore::board_review_page` reads contexts with it, so both
    /// pick the same rows.
    pub fn is_page_candidate(&self, cursor: Option<(i64, &str)>) -> bool {
        is_page_candidate(
            self.finalized_at,
            self.terminal_at,
            &self.background_task_id,
            cursor,
        )
    }
}

/// A result-bearing execution for the board-review sink. It needs no declaration body.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BoardReviewExecution {
    pub work_item_id: String,
    pub background_task_id: String,
    pub task_state: String,
    pub finalized_at: Option<i64>,
    pub terminal_at: i64,
    pub worktree_json: Option<String>,
}

impl BoardReviewExecution {
    pub fn is_page_candidate(&self, cursor: Option<(i64, &str)>) -> bool {
        is_page_candidate(
            self.finalized_at,
            self.terminal_at,
            &self.background_task_id,
            cursor,
        )
    }

    fn from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            work_item_id: row.get(0)?,
            background_task_id: row.get(1)?,
            task_state: row.get(2)?,
            finalized_at: row.get(3)?,
            terminal_at: row.get(4)?,
            worktree_json: row.get(5)?,
        })
    }
}

fn is_page_candidate(
    finalized_at: Option<i64>,
    terminal_at: i64,
    task: &str,
    cursor: Option<(i64, &str)>,
) -> bool {
    finalized_at.is_none() && cursor.is_none_or(|after| (terminal_at, task) > after)
}

/// A `work.unsettled` read: see `AlfonsoCoreStore::board_review_page`.
#[derive(Debug)]
pub struct BoardReviewPage {
    /// Every board-review execution the caller may see, in list order.
    pub executions: Vec<BoardReviewExecution>,
    /// The context of each execution on the requested page, by background task id.
    pub contexts: HashMap<String, BoardReviewContext>,
}

/// The owner and dependents of one unsettled execution, for readers that nudge
/// the head who must settle it. The owning head is the session that launched
/// the background task; its agent is resolved by the caller.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnsettledWorkContext {
    pub title: String,
    pub campaign_id: Option<String>,
    pub parent_session_id: Option<String>,
    /// The branch that the work started from and is merged into, as named at the
    /// launch or by the campaign.
    pub launch_base: Option<String>,
    /// Campaign items with a `blocks` edge from this item that are neither done
    /// nor cancelled, as `(item_id, title)` ordered by item id. A cancelled
    /// dependent no longer waits; a done one has already moved past the edge.
    pub blocks: Vec<(String, String)>,
    /// Pending slices released by settling this slice, including transitive
    /// followers whose other dependencies are already done or released with it.
    pub unblocks: usize,
    /// At most four campaign-local aliases, ordered lexically.
    pub unblocks_aliases: Vec<String>,
}

#[derive(Debug)]
pub struct BoardReviewContext {
    pub context: UnsettledWorkContext,
    /// The live agent that launched the execution, or `None` when no single
    /// live agent holds the launching session.
    pub agent_id: Option<String>,
}

// The fleet token ignores clocks and ordinary progress, but the list uses the task's
// terminal time. A thirty-second ceiling keeps the list fresh for the board-tidy
// flow (which runs every five minutes) without rescanning on every progress write.
const BOARD_REVIEW_MAX_AGE: Duration = Duration::from_secs(30);

#[derive(Default)]
pub(crate) struct BoardReviewCache {
    held: Option<CachedBoardReview>,
    #[cfg(test)]
    scans: usize,
}

struct CachedBoardReview {
    loaded_at: Instant,
    list_revision: u64,
    task_token: Vec<u8>,
    manager_revision: Option<u64>,
    rows: Vec<BoardReviewRow>,
}

struct BoardReviewRow {
    execution: BoardReviewExecution,
    launching_session: Option<String>,
}

prefrontal_core::held_bytes!(entries(held) BoardReviewCache { held });
prefrontal_core::held_bytes!(entries(rows) CachedBoardReview { task_token, rows });
prefrontal_core::held_bytes!(BoardReviewRow {
    execution,
    launching_session
});
prefrontal_core::held_bytes!(BoardReviewExecution {
    work_item_id,
    background_task_id,
    task_state,
    worktree_json
});

impl AlfonsoCoreStore {
    /// One `work.unsettled` page: the board-review executions `owner` may see
    /// (every agent's when `None`), plus the context and owner of each execution
    /// on the page that resumes after `cursor` and holds at most `limit`
    /// executions (see [`BoardReviewExecution::is_page_candidate`]).
    ///
    /// Calls for an owner share the execution list, but check ownership and
    /// read that owner's page contexts in the current transaction.
    pub fn board_review_page(
        &self,
        owner: Option<&str>,
        cursor: Option<(i64, &str)>,
        limit: usize,
    ) -> Result<BoardReviewPage, WorkGraphStoreError> {
        // Take the cache lock before opening the snapshot so concurrent heads
        // share a single fill instead of running the same scan in parallel.
        let mut cache = owner.filter(|_| !self.is_read_only()).map(|_| {
            self.board_review_cache
                .lock()
                .unwrap_or_else(|error| error.into_inner())
        });
        let feed = self.change_feed();
        let list_before = cache.as_ref().and_then(|_| feed.board_review_revision());
        let manager_before = cache.as_ref().and_then(|_| feed.manager_task_revision());
        self.with_read(|connection| {
            let executions = match (owner, cache.as_mut()) {
                (Some(owner), Some(cache)) => {
                    cache.executions(connection, owner, feed, list_before, manager_before)?
                }
                _ => read_board_review_executions(connection, owner)?,
            };
            drop(cache);
            let mut contexts = HashMap::new();
            for execution in executions
                .iter()
                .filter(|execution| execution.is_page_candidate(cursor))
                .take(limit)
            {
                self.note_unsettled_context_read();
                // The list joined the work item in this same read, so it exists.
                let Some(context) = unsettled_work_context_conn(
                    connection,
                    &execution.work_item_id,
                    &execution.background_task_id,
                )?
                else {
                    continue;
                };
                let agent_id = match (owner, context.parent_session_id.as_deref()) {
                    // The list query already required this owner.
                    (Some(owner), _) => Some(owner.to_owned()),
                    (None, Some(session)) => {
                        match Self::resolve_live_agent_id_by_session_id_tx(connection, session)? {
                            ResolveSessionAgent::Live(agent_id) => Some(agent_id),
                            // No single live agent holds the launching session any more.
                            ResolveSessionAgent::Ambiguous | ResolveSessionAgent::NotFound => None,
                        }
                    }
                    (None, None) => None,
                };
                contexts.insert(
                    execution.background_task_id.clone(),
                    BoardReviewContext { context, agent_id },
                );
            }
            Ok(BoardReviewPage {
                executions,
                contexts,
            })
        })
        .map_err(err)
    }

    pub(super) fn read_unsettled_work_executions(
        &self,
        campaign_id: Option<&str>,
        caller_directory: Option<&str>,
        board_review: bool,
    ) -> Result<Vec<UnsettledWorkExecution>, WorkGraphStoreError> {
        // Flow board reads hold the writer lock while projecting state, so this query uses the reader pool.
        self.with_read(|connection| {
            read_unsettled_work_executions_conn(
                connection,
                campaign_id,
                caller_directory,
                board_review,
                None,
            )
        })
        .map_err(err)
    }

    /// The first unsettled execution for an item in the caller's directory, in
    /// list order. When a delivery has already been selected, only it can match.
    pub fn unsettled_work_execution_for_item(
        &self,
        work_item_id: &str,
        caller_directory: &str,
        selected_execution_id: Option<&str>,
    ) -> Result<Option<UnsettledWorkExecution>, WorkGraphStoreError> {
        let directory = directory_key(caller_directory);
        self.with_read(|connection| {
            connection
                .prepare_cached(&unsettled_executions_sql(
                    false, true, false, false, true, true,
                ))?
                .query_row(
                    params![work_item_id, selected_execution_id, directory],
                    row_to_unsettled_execution,
                )
                .optional()
        })
        .map_err(err)
    }

    /// Read the title, campaign, launching session and still-waiting campaign
    /// dependents for one execution returned by `list_unsettled_work_executions`.
    /// `None` when the work item no longer exists.
    pub fn unsettled_work_context(
        &self,
        work_item_id: &str,
        background_task_id: &str,
    ) -> Result<Option<UnsettledWorkContext>, WorkGraphStoreError> {
        self.note_unsettled_context_read();
        self.with_read(|connection| {
            unsettled_work_context_conn(connection, work_item_id, background_task_id)
        })
        .map_err(err)
    }

    fn note_unsettled_context_read(&self) {
        #[cfg(feature = "test-support")]
        self.unsettled_context_reads
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    /// How many execution contexts `unsettled_work_context` and
    /// `board_review_page` have read since the store opened.
    #[cfg(feature = "test-support")]
    pub fn unsettled_context_read_count(&self) -> usize {
        self.unsettled_context_reads
            .load(std::sync::atomic::Ordering::Relaxed)
    }
}

impl BoardReviewCache {
    fn executions(
        &mut self,
        connection: &Connection,
        owner: &str,
        feed: &ChangeFeed,
        list_before: Option<u64>,
        manager_before: Option<u64>,
    ) -> rusqlite::Result<Vec<BoardReviewExecution>> {
        // Check the fence on both sides of acquiring the snapshot: a commit
        // can be visible to SQLite before it is published by the writer.
        let token = list_before.and_then(|before| {
            let task_token = crate::fleet_status::work_token_in(connection).unwrap_or(None)?;
            (feed.board_review_revision() == Some(before)).then_some((before, task_token))
        });
        let Some((list_revision, task_token)) = token else {
            self.note_scan();
            return read_board_review_executions(connection, Some(owner));
        };
        let Some(session) = live_owner_session(connection, owner)? else {
            return Ok(Vec::new());
        };
        let manager_revision =
            manager_before.filter(|before| feed.manager_task_revision() == Some(*before));
        if let Some(held) = self.held.as_ref().filter(|held| {
            held.list_revision == list_revision
                && held.task_token == task_token
                && held.loaded_at.elapsed() < BOARD_REVIEW_MAX_AGE
        }) {
            // Never disclose a row based on a cached launching session if a
            // task commit could have changed that session in the meantime.
            let recheck_launch =
                manager_revision.is_none() || held.manager_revision != manager_revision;
            return owned_executions(connection, &held.rows, &session, recheck_launch);
        }

        self.note_scan();
        let loaded_at = Instant::now();
        let rows =
            read_unsettled_executions_conn(connection, None, None, true, None, false, |row| {
                Ok(BoardReviewRow {
                    execution: BoardReviewExecution::from_row(row)?,
                    launching_session: row.get("parent_session_id")?,
                })
            })?;
        let owned = owned_executions(connection, &rows, &session, false)?;
        if feed.board_review_revision() == Some(list_revision) {
            self.held = Some(CachedBoardReview {
                loaded_at,
                list_revision,
                task_token,
                manager_revision,
                rows,
            });
        }
        Ok(owned)
    }

    fn note_scan(&mut self) {
        #[cfg(test)]
        {
            self.scans += 1;
        }
    }
}

fn live_owner_session(connection: &Connection, owner: &str) -> rusqlite::Result<Option<String>> {
    let session: Option<String> = connection
        .prepare_cached(
            "SELECT json_extract(residence_address_json,'$.session') AS session
               FROM agent WHERE agent_id=?1 AND terminal_reason IS NULL
                 AND typeof(session)='text' AND session<>''",
        )?
        .query_row([owner], |row| row.get(0))
        .optional()?;
    let Some(session) = session else {
        return Ok(None);
    };
    match AlfonsoCoreStore::resolve_live_agent_id_by_session_id_tx(connection, &session)? {
        ResolveSessionAgent::Live(agent_id) if agent_id == owner => Ok(Some(session)),
        _ => Ok(None),
    }
}

fn owned_executions(
    connection: &Connection,
    rows: &[BoardReviewRow],
    session: &str,
    recheck_launch: bool,
) -> rusqlite::Result<Vec<BoardReviewExecution>> {
    let mut launch = recheck_launch
        .then(|| {
            connection.prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM manager_task
              WHERE background_task_id=?1 AND +parent_session_id=?2)",
            )
        })
        .transpose()?;
    let mut owned = Vec::new();
    for row in rows
        .iter()
        .filter(|row| row.launching_session.as_deref() == Some(session))
    {
        if let Some(launch) = &mut launch {
            if !launch.query_row(params![row.execution.background_task_id, session], |row| {
                row.get::<_, bool>(0)
            })? {
                continue;
            }
        }
        owned.push(row.execution.clone());
    }
    Ok(owned)
}

/// The terminal-execution list behind the waiting list, `work show`, and
/// `work.unsettled`. Parameters are numbered in this
/// order: item and its optional selected execution, campaign, directory, owner.
///
/// The SQL names `work_item_executions_reviewable_idx` for the executions: with
/// no planner statistics SQLite otherwise walks
/// `work_item_executions_background_owner_unique`, which holds every execution
/// that was never adopted, settled history included, so each call visited all of
/// history before `terminal_state IS NULL` rejected it. The reviewable index
/// holds only executions that are still open.
///
/// `owner` keeps only executions whose launching session is held by that live
/// agent and by no other live agent, the rule
/// `AlfonsoCoreStore::resolve_live_agent_id_by_session_id` applies. The unary `+`
/// strips the column's text affinity so the session compares exactly as that
/// lookup's bound parameter does.
pub(crate) fn unsettled_executions_sql(
    campaign: bool,
    directory: bool,
    board_review: bool,
    owner: bool,
    item: bool,
    details: bool,
) -> String {
    let mut sql = format!(
        include_str!("../work_unsettled_executions.sql"),
        details = if details {
            include_str!("../work_unsettled_execution_details.sql")
        } else {
            ""
        },
        needs_selection = if board_review {
            crate::work_list::NEEDS_DELIVERY_SELECTION_SQL
        } else {
            "0"
        },
        unsettled_predicate = UNSETTLED_EXECUTION_PREDICATE,
    );
    let mut parameters = 0;
    let mut next = || {
        parameters += 1;
        format!("?{parameters}")
    };
    if item {
        let item = next();
        let execution = next();
        sql.push_str(&format!(
            " AND x.work_item_id={item}
              AND ({execution} IS NULL OR x.background_task_id={execution})"
        ));
    }
    if campaign {
        sql.push_str(&format!(" AND wi.campaign_id={}", next()));
    }
    if directory {
        // Campaign items use their consult's caller directory. Standalone
        // executions use the origin copied from the manager task when the
        // link was created (or by the bounded migration backfill). A missing
        // origin never matches a project and remains visible only when an
        // executive/operator read deliberately omits caller_directory.
        let directory = next();
        sql.push_str(&format!(
            " AND (CASE WHEN wi.campaign_id IS NULL
                     THEN x.origin_directory={directory}
                     ELSE EXISTS (SELECT 1 FROM consult c
                                    WHERE c.consult_id=wi.campaign_id
                                      AND c.caller_directory={directory})
                   END)"
        ));
    }
    if owner {
        let owner = next();
        sql.push_str(&format!(
            " AND +t.parent_session_id<>''
              AND +t.parent_session_id=(SELECT json_extract(o.residence_address_json,'$.session')
                    FROM agent o WHERE o.agent_id={owner} AND o.terminal_reason IS NULL)
              AND NOT EXISTS (SELECT 1 FROM agent other
                    WHERE other.agent_id<>{owner} AND other.terminal_reason IS NULL
                      AND json_extract(other.residence_address_json,'$.session')=+t.parent_session_id)"
        ));
    }
    if board_review {
        sql.push_str(" AND has_result");
    }
    sql.push_str(" ORDER BY COALESCE(t.completed_at,t.time_updated),x.background_task_id");
    if item {
        sql.push_str(" LIMIT 1");
    }
    sql
}

/// Every rendering of [`unsettled_executions_sql`], for plan checks.
#[cfg(test)]
pub(crate) fn unsettled_executions_sql_variants() -> Vec<String> {
    let mut variants = Vec::new();
    for flags in 0..16 {
        variants.push(unsettled_executions_sql(
            flags & 1 != 0,
            flags & 2 != 0,
            flags & 4 != 0,
            flags & 8 != 0,
            false,
            true,
        ));
    }
    variants.push(unsettled_executions_sql(
        false, true, false, false, true, true,
    ));
    for owner in [false, true] {
        variants.push(unsettled_executions_sql(
            false, false, true, owner, false, false,
        ));
    }
    variants
}

fn read_unsettled_work_executions_conn(
    connection: &Connection,
    campaign_id: Option<&str>,
    caller_directory: Option<&str>,
    board_review: bool,
    owner: Option<&str>,
) -> rusqlite::Result<Vec<UnsettledWorkExecution>> {
    read_unsettled_executions_conn(
        connection,
        campaign_id,
        caller_directory,
        board_review,
        owner,
        true,
        row_to_unsettled_execution,
    )
}

fn read_board_review_executions(
    connection: &Connection,
    owner: Option<&str>,
) -> rusqlite::Result<Vec<BoardReviewExecution>> {
    read_unsettled_executions_conn(
        connection,
        None,
        None,
        true,
        owner,
        false,
        BoardReviewExecution::from_row,
    )
}

fn read_unsettled_executions_conn<T>(
    connection: &Connection,
    campaign_id: Option<&str>,
    caller_directory: Option<&str>,
    board_review: bool,
    owner: Option<&str>,
    details: bool,
    decode: impl Fn(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
) -> rusqlite::Result<Vec<T>> {
    let directory = caller_directory.map(directory_key);
    let mut statement = connection.prepare_cached(&unsettled_executions_sql(
        campaign_id.is_some(),
        directory.is_some(),
        board_review,
        owner.is_some(),
        false,
        details,
    ))?;
    let parameters = campaign_id
        .into_iter()
        .chain(directory.as_deref())
        .chain(owner)
        .collect::<Vec<_>>();
    let mut rows = statement.query(rusqlite::params_from_iter(parameters))?;
    let mut selection = crate::work_list::WaitingDeliveryFilter::new(connection);
    let mut executions = Vec::new();
    while let Some(row) = rows.next()? {
        if !board_review
            || !row.get::<_, bool>("needs_selection")?
            || selection.accepts(row.get_ref(0)?.as_str()?, row.get_ref(1)?.as_str()?)?
        {
            executions.push(decode(row)?);
        }
    }
    Ok(executions)
}

fn unsettled_work_context_conn(
    connection: &Connection,
    work_item_id: &str,
    background_task_id: &str,
) -> rusqlite::Result<Option<UnsettledWorkContext>> {
    let Some((title, campaign_id, parent_session_id, launch_base)) = connection
        .prepare_cached(concat!(
            "SELECT wi.title,wi.campaign_id,
                    (SELECT t.parent_session_id FROM manager_task t
                      WHERE t.background_task_id=?2),",
            crate::work_list::launch_base_sql!(),
            " FROM work_items wi WHERE wi.id=?1",
        ))?
        .query_row(params![work_item_id, background_task_id], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, Option<String>>(1)?,
                row.get::<_, Option<String>>(2)?,
                row.get::<_, Option<String>>(3)?,
            ))
        })
        .optional()?
    else {
        return Ok(None);
    };
    let blocks = connection
        .prepare_cached(
            "SELECT b.id,b.title FROM work_item_deps d
               CROSS JOIN work_items b ON b.id=d.to_id
              WHERE d.from_id=?1 AND d.type='blocks'
                AND b.campaign_id IS NOT NULL
                AND b.status NOT IN ('done','cancelled')
              ORDER BY b.id",
        )?
        .query_map(params![work_item_id], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let (unblocks, unblocks_aliases) = settling_unblocks_conn(connection, work_item_id)?;
    Ok(Some(UnsettledWorkContext {
        title,
        campaign_id,
        parent_session_id: parent_session_id.filter(|session| !session.is_empty()),
        launch_base,
        blocks,
        unblocks,
        unblocks_aliases,
    }))
}

fn settling_unblocks_conn(
    connection: &Connection,
    item_id: &str,
) -> rusqlite::Result<(usize, Vec<String>)> {
    // Walk outward from the item. On an empty branch there is no reason to
    // scan open items or test their ancestors just to find no match.
    let mut statement = connection.prepare_cached(
        "WITH RECURSIVE downstream(id) AS (
           SELECT root.id FROM work_items root
            WHERE root.id=?1 AND root.campaign_id IS NOT NULL
              AND root.campaign_role GLOB 's[0-9]*' AND root.campaign_role NOT LIKE '%v'
           UNION
           SELECT d.to_id FROM downstream prior
            CROSS JOIN work_item_deps d ON d.from_id=prior.id
            CROSS JOIN work_items next ON next.id=d.to_id
            WHERE d.type='blocks'
              AND next.campaign_id=(SELECT campaign_id FROM work_items WHERE id=?1)
         )
         SELECT wi.id,wi.campaign_role,dep.from_id,blocker.status='done'
           FROM downstream CROSS JOIN work_items wi ON wi.id=downstream.id
           CROSS JOIN work_item_deps dep ON dep.to_id=wi.id AND dep.type='blocks'
           CROSS JOIN work_items blocker ON blocker.id=dep.from_id
          WHERE wi.id<>?1
            AND wi.campaign_role GLOB 's[0-9]*' AND wi.campaign_role NOT LIKE '%v'
            AND wi.status='open' AND wi.claimed_by IS NULL
            AND NOT EXISTS (
              WITH RECURSIVE ancestors(id) AS (
                SELECT wi.parent_id UNION
                SELECT parent.parent_id FROM work_items parent JOIN ancestors a ON parent.id=a.id
              )
              SELECT 1 FROM ancestors JOIN work_items parent ON parent.id=ancestors.id
               WHERE parent.status='cancelled'
            )
          ORDER BY wi.campaign_role,wi.id,dep.from_id",
    )?;
    let rows = statement
        .query_map(params![item_id], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, bool>(3)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut candidates: BTreeMap<String, (String, Vec<(String, bool)>)> = BTreeMap::new();
    for (id, alias, blocker, done) in rows {
        candidates
            .entry(id)
            .or_insert_with(|| (alias, Vec::new()))
            .1
            .push((blocker, done));
    }
    // Treat each newly released slice as eventually settled to include transitive
    // dependents, but never count a slice still held by an unrelated dependency.
    let mut released = HashSet::from([item_id.to_owned()]);
    loop {
        let before = released.len();
        for (id, (_, blockers)) in &candidates {
            if blockers
                .iter()
                .any(|(blocker, _)| released.contains(blocker))
                && blockers
                    .iter()
                    .all(|(blocker, done)| *done || released.contains(blocker))
            {
                released.insert(id.clone());
            }
        }
        if released.len() == before {
            break;
        }
    }
    let mut aliases = candidates
        .into_iter()
        .filter(|(id, _)| released.contains(id))
        .map(|(_, (alias, _))| alias)
        .collect::<Vec<_>>();
    aliases.sort();
    let count = aliases.len();
    aliases.truncate(4);
    Ok((count, aliases))
}
