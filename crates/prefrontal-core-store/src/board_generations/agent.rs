//! Agent-keyed generation projection installed by the board cutover.
use std::collections::{BTreeMap, BTreeSet, HashMap};

use rusqlite::{params, Connection, OptionalExtension};

use crate::board_versions::Refs;

mod triggers;
pub(super) use triggers::install as install_triggers;
pub use triggers::AGENT_INPUTS;

pub(crate) fn installed(conn: &Connection) -> rusqlite::Result<bool> {
    conn.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('board_owner_generation') WHERE name='agent')",
    )?
    .query_row([], |row| row.get(0))
}

/// Return the validator from the same snapshot used to render the agent's board.
pub fn agent_validator(conn: &Connection, agent: &str) -> rusqlite::Result<Option<String>> {
    conn.prepare_cached("SELECT s.incarnation || ':board-agent:' || g.generation FROM board_owner_generation g JOIN board_generation_state s ON s.singleton=1 WHERE g.agent=?1")?
        .query_row([agent], |r| r.get(0)).optional()
}

#[derive(Debug)]
pub(crate) struct AgentGenerations {
    pub(crate) incarnation: String,
    pub(crate) by_agent: BTreeMap<String, i64>,
}

/// Read the fleet's generation keys in bulk, in the caller's read snapshot.
pub(crate) fn agent_generations(conn: &Connection) -> rusqlite::Result<Option<AgentGenerations>> {
    if !installed(conn)? {
        return Ok(None);
    }
    let incarnation = conn
        .prepare_cached("SELECT incarnation FROM board_generation_state WHERE singleton=1")?
        .query_row([], |row| row.get(0))
        .optional()?;
    let Some(incarnation) = incarnation else {
        return Ok(None);
    };
    let by_agent = conn
        .prepare_cached("SELECT agent,generation FROM board_owner_generation")?
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?;
    Ok(Some(AgentGenerations {
        incarnation,
        by_agent,
    }))
}

pub(crate) fn finish(conn: &Connection) -> rusqlite::Result<()> {
    finish_dirty(conn, true)
}

pub(super) fn finish_receipt_deletes(conn: &Connection) -> rusqlite::Result<()> {
    finish_dirty(conn, false)
}

fn finish_dirty(conn: &Connection, reconcile: bool) -> rusqlite::Result<()> {
    let dirty = conn
        .prepare_cached(
            "SELECT agent FROM board_generation_dirty_owner
         UNION SELECT d.owner FROM board_generation_pending p
         CROSS JOIN board_dependency d ON d.kind=p.kind AND d.object_key=p.object_key",
        )?
        .query_map([], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if dirty.is_empty() {
        conn.prepare_cached("DELETE FROM board_generation_pending WHERE EXISTS(SELECT 1 FROM board_generation_pending)")?.execute([])?;
        return Ok(());
    }
    let mut surviving =
        conn.prepare_cached("SELECT EXISTS(SELECT 1 FROM board_generation_owners WHERE agent=?1)")?;
    let owners = dirty
        .into_iter()
        .map(|owner| {
            let exists = surviving.query_row([&owner], |r| r.get::<_, bool>(0))?;
            Ok((owner, exists))
        })
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if reconcile {
        reconcile_dependencies(conn, &owners)?;
    }
    let mut bump = conn.prepare_cached(
        "INSERT INTO board_owner_generation SELECT ?1,seq+1 FROM change_seq WHERE singleton=1
         ON CONFLICT(agent) DO UPDATE SET generation=excluded.generation",
    )?;
    let mut drop_owner =
        conn.prepare_cached("DELETE FROM board_owner_generation WHERE agent=?1")?;
    let mut queue =
        conn.prepare_cached("INSERT OR IGNORE INTO board_change_pending VALUES (?1)")?;
    for (owner, exists) in owners {
        if exists {
            // Take the next global sequence number, so a head whose board was
            // deleted and created again never repeats a version from its earlier board.
            bump.execute([&owner])?;
            queue.execute([&owner])?;
        } else if drop_owner.execute([&owner])? != 0 {
            queue.execute([&owner])?;
        }
    }
    conn.execute_batch(
        "DELETE FROM board_generation_pending; DELETE FROM board_generation_dirty_owner;",
    )
}

fn reconcile_dependencies(conn: &Connection, owners: &[(String, bool)]) -> rusqlite::Result<()> {
    let mut sources = Sources::new(conn)?;
    for (owner, exists) in owners {
        if *exists {
            sources.load_roots(owner)?;
        }
    }
    let mut current =
        conn.prepare_cached("SELECT kind,object_key FROM board_dependency WHERE owner=?1")?;
    let mut add = conn.prepare_cached("INSERT INTO board_dependency VALUES(?1,?2,?3)")?;
    let mut remove = conn.prepare_cached(
        "DELETE FROM board_dependency WHERE kind=?1 AND object_key=?2 AND owner=?3",
    )?;
    for (owner, exists) in owners {
        let before = current
            .query_map([owner], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<rusqlite::Result<BTreeSet<_>>>()?;
        let after = if *exists {
            sources.collect(owner)?
        } else {
            BTreeSet::new()
        };
        for (kind, key) in before.difference(&after) {
            remove.execute(params![kind, key, owner])?;
        }
        for (kind, key) in after.difference(&before) {
            add.execute(params![kind, key, owner])?;
        }
    }
    Ok(())
}

pub(crate) fn rebuild_if_inconsistent(conn: &Connection) -> rusqlite::Result<bool> {
    let consistent = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM board_generation_state WHERE singleton=1)
             AND NOT EXISTS(SELECT agent FROM board_generation_owners EXCEPT SELECT agent FROM board_owner_generation)
             AND NOT EXISTS(SELECT agent FROM board_owner_generation EXCEPT SELECT agent FROM board_generation_owners)
             AND NOT EXISTS(SELECT 1 FROM board_owner_generation g WHERE NOT EXISTS(
                 SELECT 1 FROM board_dependency d WHERE d.owner=g.agent AND d.kind='board' AND d.object_key=g.agent))
             AND NOT EXISTS(SELECT 1 FROM board_generation_pending)
             AND NOT EXISTS(SELECT 1 FROM board_generation_dirty_owner)", [], |r| r.get::<_, bool>(0),
    )?;
    if consistent {
        return Ok(false);
    }
    rebuild(conn)?;
    Ok(true)
}

fn rebuild(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute_batch(
        "DELETE FROM board_dependency;
         DELETE FROM board_generation_pending;
         DELETE FROM board_generation_dirty_owner;
         DELETE FROM board_generation_state;
         INSERT INTO board_generation_state VALUES(1, lower(hex(randomblob(16))));
         INSERT INTO board_generation_dirty_owner
             SELECT agent FROM board_generation_owners UNION SELECT agent FROM board_owner_generation;",
    )?;
    Ok(())
}

// A board renders its live lanes only, while retired lanes and items stay in
// the store for good. Walk the live lanes and seek into each one's rows.
const LIVE_ITEMS_SQL: &str =
    "SELECT i.id,i.wait_ref,i.wait_on,i.state='blocked' AND i.eta_ms IS NULL
     FROM board_lane l INDEXED BY board_live_lane_position
     CROSS JOIN board_item i INDEXED BY board_item_lane_position
     WHERE l.agent=?1 AND l.retired_at IS NULL AND i.agent=l.agent AND i.lane_id=l.id
       AND i.retired_at IS NULL";
const LIVE_ATTACHMENTS_SQL: &str =
    "SELECT a.attachment_id FROM board_lane l INDEXED BY board_live_lane_position
     CROSS JOIN board_lane_attachment a
     WHERE l.agent=?1 AND l.retired_at IS NULL AND a.agent=l.agent AND a.lane_id=l.id";

#[derive(Default)]
struct ItemWait {
    reference: Option<String>,
    on: Option<String>,
    needs_eta: bool,
}

impl ItemWait {
    fn read(row: &rusqlite::Row<'_>, start: usize) -> rusqlite::Result<Self> {
        Ok(Self {
            reference: row.get(start)?,
            on: row.get(start + 1)?,
            needs_eta: row.get(start + 2)?,
        })
    }

    fn follow(&self, refs: &mut Refs) {
        refs.wait(
            self.reference.as_deref(),
            self.on.as_deref(),
            self.needs_eta,
        );
    }
}

/// All dirty owners share the same source cache. Load roots first, then query
/// each additional target row at most once, including missing targets.
struct Sources<'a> {
    conn: &'a Connection,
    local_machine: Option<String>,
    /// The live items of each dirty owner. A wait can also name a retired item,
    /// which `targets` holds.
    boards: HashMap<String, HashMap<String, ItemWait>>,
    local_residences: HashMap<String, bool>,
    targets: HashMap<(String, String), Option<ItemWait>>,
}

impl<'a> Sources<'a> {
    fn new(conn: &'a Connection) -> rusqlite::Result<Self> {
        let local_machine = conn
            .query_row(
                "SELECT machine_id FROM machine_binding WHERE binding_kind='local'",
                [],
                |r| r.get(0),
            )
            .optional()?;
        Ok(Self {
            conn,
            local_machine,
            boards: HashMap::new(),
            local_residences: HashMap::new(),
            targets: HashMap::new(),
        })
    }

    fn load_roots(&mut self, owner: &str) -> rusqlite::Result<()> {
        let mut stmt = self.conn.prepare_cached(LIVE_ITEMS_SQL)?;
        self.boards.insert(
            owner.to_owned(),
            stmt.query_map([owner], |row| Ok((row.get(0)?, ItemWait::read(row, 1)?)))?
                .collect::<rusqlite::Result<_>>()?,
        );
        Ok(())
    }

    fn local_residence(&mut self, agent: &str) -> rusqlite::Result<bool> {
        use std::collections::hash_map::Entry;
        match self.local_residences.entry(agent.to_owned()) {
            Entry::Occupied(residence) => Ok(*residence.get()),
            Entry::Vacant(residence) => {
                let local = self.conn.prepare_cached("SELECT EXISTS(SELECT 1 FROM agent WHERE agent_id=?1 AND residence_machine_id=?2)")?
                    .query_row(params![agent, self.local_machine], |row| row.get::<_, bool>(0))?;
                Ok(*residence.insert(local))
            }
        }
    }

    fn collect(&mut self, owner: &str) -> rusqlite::Result<BTreeSet<(String, String)>> {
        let mut refs = Refs::default();
        let mut result = BTreeSet::from([("board".into(), owner.into())]);
        let roots = &self.boards[owner];
        let mut visited = BTreeSet::new();
        for (id, wait) in roots {
            visited.insert((owner.to_owned(), id.clone()));
            wait.follow(&mut refs);
        }
        while let Some((agent, item)) = refs.items.pop_first() {
            if !visited.insert((agent.clone(), item.clone())) {
                continue;
            }
            result.insert(("item".into(), format!("{agent}/{item}")));
            result.insert(("item_residence".into(), agent.clone()));
            if !self.local_residence(&agent)? {
                continue;
            }
            let live = self.boards.get(&agent).and_then(|rows| rows.get(&item));
            let target = if live.is_some() {
                live
            } else {
                use std::collections::hash_map::Entry;
                match self.targets.entry((agent, item)) {
                    Entry::Occupied(entry) => entry.into_mut().as_ref(),
                    Entry::Vacant(entry) => {
                        let (agent, item) = entry.key();
                        let wait = self.conn.prepare_cached(
                            "SELECT wait_ref,wait_on,state='blocked' AND eta_ms IS NULL FROM board_item WHERE agent=?1 AND id=?2",
                        )?.query_row(params![agent, item], |row| ItemWait::read(row, 0)).optional()?;
                        entry.insert(wait).as_ref()
                    }
                }
            };
            if let Some(target) = target {
                target.follow(&mut refs);
            }
        }
        let conn = self.conn;
        let mut attachments = conn.prepare_cached(LIVE_ATTACHMENTS_SQL)?;
        for attachment in attachments.query_map([owner], |row| row.get::<_, String>(0))? {
            refs.attachment(&attachment?);
        }
        let head = crate::residence_session::board_head(conn, owner)?.map(|head| head.session_id);
        if let Some(session) = &head {
            result.insert(("head_session".into(), session.clone()));
            let mut asks = conn.prepare_cached(crate::board_versions::ASK_SQL)?;
            for ask in asks.query_map([session], |r| r.get::<_, String>(0))? {
                refs.asks.insert(ask?);
            }
            let directory =
                match crate::peer_messages::directory_for_external_session(conn, session) {
                    Ok(path) => path,
                    // A corrupt directory cannot name a work dependency. Keep
                    // tracking its session so repairing it invalidates the board.
                    Err(
                        rusqlite::Error::InvalidColumnType(..) | rusqlite::Error::Utf8Error(..),
                    ) => None,
                    Err(error) => return Err(error),
                };
            if let Some(path) = directory {
                let mut work = conn.prepare_cached(crate::work_graph::BOARD_SUMMARY_WORK_SQL)?;
                for item in work.query_map([&path], |r| r.get::<_, String>(0))? {
                    refs.work.insert(item?);
                }
                result.insert(("directory".into(), path));
            }
        }
        refs.finish(conn, head.as_deref(), &mut result)?;
        let mut executions = conn.prepare_cached(
            "SELECT background_task_id FROM work_item_executions WHERE work_item_id=?1",
        )?;
        let mut tasks = Vec::new();
        for (kind, key) in &result {
            if kind == "work" {
                for task in executions.query_map([key], |r| r.get::<_, String>(0))? {
                    tasks.push(("task".into(), task?));
                }
            }
        }
        result.extend(tasks);
        Ok(result)
    }
}

#[cfg(test)]
mod tests;
