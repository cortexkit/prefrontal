use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use super::*;
use crate::fonso_admission::{AdmissionMarkers, FonsoWait, FONSO_ROLE_SQL};

const STATE_KEY: &str = "notices.fonso_admission_wait";
const DELAY_MS: i64 = 10 * 60_000;

#[derive(Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Episode {
    reason: String,
    since: i64,
}

#[derive(Debug, Deserialize, Serialize, PartialEq, Eq)]
struct ScanState {
    replacement: Option<(String, i64)>,
    restore: Option<(String, i64)>,
    episodes: BTreeMap<String, Episode>,
}

type OpenWords = (String, Option<String>, Option<String>);

#[derive(Default)]
struct Scan {
    old: Option<ScanState>,
    next: Option<ScanState>,
    tell: Vec<(String, UserNoticeContent)>,
    close: Vec<String>,
}

fn json_error(error: serde_json::Error) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(error))
}

fn input(conn: &Connection) -> rusqlite::Result<(AdmissionMarkers, Option<ScanState>)> {
    let mut markers = AdmissionMarkers::default();
    let mut state = None;
    let mut statement = conn.prepare_cached(&format!(
        "SELECT key,value_json FROM module_config WHERE key IN {} OR key=?1",
        AdmissionMarkers::KEYS,
    ))?;
    let mut rows = statement.query([STATE_KEY])?;
    while let Some(row) = rows.next()? {
        let key: String = row.get(0)?;
        let value: String = row.get(1)?;
        if key == STATE_KEY {
            state = Some(serde_json::from_str(&value).map_err(json_error)?);
        } else {
            markers.load(&key, &value)?;
        }
    }
    Ok((markers, state))
}

fn candidates(conn: &Connection) -> rusqlite::Result<BTreeMap<String, String>> {
    conn.prepare_cached(&format!(
        "SELECT agent_id,coalesce(nullif(trim(name),''),agent_id) FROM agent a
         WHERE {FONSO_ROLE_SQL} AND terminal_reason IS NULL
           AND (EXISTS(SELECT 1 FROM agent_runtime r WHERE r.agent_id=a.agent_id)
             OR EXISTS(SELECT 1 FROM agent_residence d WHERE d.agent_id=a.agent_id)
             OR EXISTS(SELECT 1 FROM entorhinal_residence e WHERE e.agent_id=a.agent_id AND e.status='held_here' AND e.epoch>0))"
    ))?
    .query_map([], |r| Ok((r.get(0)?, clip(&r.get::<_, String>(1)?, 40))))?
    .collect()
}

fn already_told(
    conn: &Connection,
    markers: &AdmissionMarkers,
    reason: FonsoWait,
) -> rusqlite::Result<BTreeSet<String>> {
    let (sql, key) = match reason {
        FonsoWait::ChatMissing => (
            "SELECT subject_agent_id FROM user_notice WHERE sender_kind='system' AND sender_id='system'
             AND key=?1||subject_agent_id",
            markers.restore_run().map(|run| SystemNoticePrefix::ChatMissing.key(&format!("{run}:"))),
        ),
        FonsoWait::ReplacementSummary => (
            "SELECT agent_id FROM replaced_computer_noticed WHERE replacement_id=?1",
            markers.replacement_id().map(str::to_owned),
        ),
        _ => return Ok(BTreeSet::new()),
    };
    let Some(key) = key else {
        return Ok(BTreeSet::new());
    };
    conn.prepare_cached(sql)?
        .query_map([key], |r| r.get(0))?
        .collect()
}

fn open_notices(conn: &Connection) -> rusqlite::Result<BTreeMap<String, OpenWords>> {
    let prefix = SystemNoticePrefix::AdmissionWait.key("");
    let after = format!("{};", prefix.strip_suffix(':').unwrap());
    conn.prepare_cached(
        "SELECT key,title,body,words_json FROM user_notice WHERE sender_kind='system' AND sender_id='system'
         AND key>?1 AND key<?2 AND resolved_at IS NULL",
    )?
    .query_map(params![prefix, after], |r| Ok((r.get(0)?, (r.get(1)?, r.get(2)?, r.get(3)?))))?
    .collect()
}

fn scan(conn: &Connection, now: i64) -> rusqlite::Result<Scan> {
    let (markers, old) = input(conn)?;
    if markers.is_empty() && old.is_none() {
        return Ok(Scan::default());
    }
    let mut due: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut active = BTreeSet::new();
    let next = if markers.is_empty() {
        None
    } else {
        let names = candidates(conn)?;
        let agents: Vec<_> = names.keys().map(String::as_str).collect();
        let waits = markers.waits(conn, &agents)?;
        let mut covered = BTreeMap::new();
        for reason in [FonsoWait::ChatMissing, FonsoWait::ReplacementSummary] {
            if waits.values().any(|wait| wait.reason == reason) {
                covered.insert(reason.reason(), already_told(conn, &markers, reason)?);
            }
        }
        let (replacement_at, restored_at) = markers.times();
        let mut state = ScanState {
            replacement: markers
                .replacement_id()
                .map(str::to_owned)
                .zip(replacement_at),
            restore: markers.restore_run().map(str::to_owned).zip(restored_at),
            episodes: BTreeMap::new(),
        };
        let previous = old
            .as_ref()
            .filter(|old| old.replacement == state.replacement && old.restore == state.restore);
        for (agent, wait) in waits {
            let reason = wait.reason.reason();
            if wait.reason == FonsoWait::NotHere
                || covered.get(reason).is_some_and(|ids| ids.contains(&agent))
            {
                continue;
            }
            let since = match previous {
                None => wait.since,
                Some(previous) => previous
                    .episodes
                    .get(&agent)
                    .filter(|episode| episode.reason == reason)
                    .map_or(now, |episode| episode.since),
            };
            let key = SystemNoticePrefix::AdmissionWait.key(reason);
            active.insert(key);
            if now.saturating_sub(since) >= DELAY_MS {
                due.entry(reason.into())
                    .or_default()
                    .push(names[&agent].clone());
            }
            state.episodes.insert(
                agent,
                Episode {
                    reason: reason.into(),
                    since,
                },
            );
        }
        Some(state)
    };
    let open = open_notices(conn)?;
    let close = open
        .keys()
        .filter(|key| !active.contains(*key))
        .cloned()
        .collect();
    let mut tell = Vec::new();
    for (reason, mut names) in due {
        let key = SystemNoticePrefix::AdmissionWait.key(&reason);
        names.sort();
        let content = crate::user_notice::own::admission_wait(
            &reason,
            &Names::new(names.iter().take(3), names.len()),
        );
        if !open.get(&key).is_some_and(|(title, body, words)| {
            *title == content.title && *body == content.body && *words == content.words_json
        }) {
            tell.push((key, content));
        }
    }
    Ok(Scan {
        old,
        next,
        tell,
        close,
    })
}

impl Scan {
    fn changed(&self) -> bool {
        self.old != self.next || !self.tell.is_empty() || !self.close.is_empty()
    }

    fn apply(self, conn: &Connection, now: i64) -> rusqlite::Result<()> {
        if self.old != self.next {
            if let Some(state) = self.next {
                let json = serde_json::to_string(&state).map_err(json_error)?;
                conn.execute(
                    "INSERT INTO module_config(key,value_json,updated_at) VALUES(?1,?2,?3)
                     ON CONFLICT(key) DO UPDATE SET value_json=excluded.value_json,updated_at=excluded.updated_at",
                    params![STATE_KEY, json, now],
                )?;
            } else {
                conn.execute("DELETE FROM module_config WHERE key=?1", [STATE_KEY])?;
            }
        }
        for key in self.close {
            close_condition(conn, &key, now)?;
        }
        for (key, content) in self.tell {
            if let Some(mut row) = get_by_key_conn(conn, "system", "system", &key)?
                .filter(|row| row.resolved_at.is_none())
            {
                // Change the list on the existing notice without making it unread or pushing again.
                row.title = content.title;
                row.body = content.body;
                row.words_json = content.words_json;
                row.updated_at = now;
                save_conn(conn, &row)?;
            } else {
                reconcile_conn(conn, &key, None, true, &content, now)?;
            }
        }
        Ok(())
    }
}

impl AlfonsoCoreStore {
    pub fn scan_fonso_admission_wait_notices(&self, now: i64) -> Result<(), CoreStoreError> {
        if !self.with_read(|conn| scan(conn, now))?.changed() {
            return Ok(());
        }
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            scan(&tx, now)?.apply(&tx, now)?;
            tx.commit()
        })
    }
}

#[cfg(test)]
mod tests;
