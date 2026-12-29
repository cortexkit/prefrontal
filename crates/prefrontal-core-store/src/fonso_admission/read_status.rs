use std::collections::BTreeMap;

use super::{missing_local_chat_sql, observed_wait, FonsoWait, FONSO_ROLE_SQL};
use crate::{
    change_feed::RESTORED_KEY,
    replaced_computer::{ReplacementState, SeenReplacement},
    restored::{self, RestoreAbortAnswer, RestoreMarker},
};
use rusqlite::Connection;

#[derive(Default)]
pub(crate) struct AdmissionMarkers {
    replacement: Option<SeenReplacement>,
    restore: Option<RestoreMarker>,
}

pub(crate) struct AdmissionWait {
    pub(crate) reason: FonsoWait,
    pub(crate) since: i64,
}

impl AdmissionMarkers {
    pub(crate) const KEYS: &str = "('replaced_computer','restored')";

    pub(crate) fn load(&mut self, key: &str, value: &str) -> rusqlite::Result<()> {
        fn decode<T: serde::de::DeserializeOwned>(value: &str) -> rusqlite::Result<T> {
            serde_json::from_str(value)
                .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
        }
        if key == RESTORED_KEY {
            self.restore = Some(decode(value)?);
        } else {
            self.replacement = Some(decode(value)?);
        }
        Ok(())
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.replacement.is_none() && self.restore.is_none()
    }

    pub(crate) fn replacement_id(&self) -> Option<&str> {
        self.replacement.as_ref().map(|m| m.replacement.id.as_str())
    }

    pub(crate) fn restore_run(&self) -> Option<&str> {
        self.restore.as_ref().map(|m| m.run.as_str())
    }

    pub(crate) fn times(&self) -> (Option<i64>, Option<i64>) {
        (
            self.replacement.as_ref().map(|m| m.seen_at_ms),
            self.restore.as_ref().map(|m| m.restored_at_ms),
        )
    }

    pub(crate) fn waits(
        &self,
        conn: &Connection,
        agents: &[&str],
    ) -> rusqlite::Result<BTreeMap<String, AdmissionWait>> {
        if agents.is_empty() || self.is_empty() {
            return Ok(BTreeMap::new());
        }
        let encoded = serde_json::to_string(agents)
            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
        let homes = match self.restore.as_ref() {
            Some(marker) if !marker.arrivals.is_empty() => {
                restored::stationary_home_waits(conn, marker)?
            }
            _ => BTreeMap::new(),
        };
        let mut query = conn.prepare_cached(&format!(
            "SELECT a.agent_id,e.status,e.epoch,coalesce(e.moving,0),e.observed_at_ms,
                EXISTS(SELECT 1 FROM inbox_move_hold_claim h WHERE h.agent_id=a.agent_id AND h.claim='replaced'),
                (SELECT updated_at FROM module_config WHERE key='restore_head_folder:'||a.agent_id),
                (SELECT cut_id FROM agent_move_incoming i WHERE i.agent_id=a.agent_id AND i.phase='adopting'),
                EXISTS(SELECT 1 FROM agent_move_incoming i WHERE i.agent_id=a.agent_id AND i.phase<>'done')
                    OR EXISTS(SELECT 1 FROM agent_move_tombstone t WHERE t.agent_id=a.agent_id),a.created_at_ms,
                COALESCE(({}),0)
             FROM json_each(?1) listed CROSS JOIN agent a ON a.agent_id=listed.value
             LEFT JOIN entorhinal_residence e ON e.agent_id=a.agent_id
             WHERE {FONSO_ROLE_SQL} AND a.terminal_reason IS NULL", missing_local_chat_sql()
        ))?;
        let mut rows = query.query([encoded])?;
        let mut waits = BTreeMap::new();
        while let Some(row) = rows.next()? {
            let agent: String = row.get(0)?;
            let status: Option<String> = row.get(1)?;
            let observed: Option<i64> = row.get(4)?;
            let residence = Residence {
                status: status.as_deref(),
                epoch: row.get::<_, Option<i64>>(2)?.unwrap_or_default(),
                moving: row.get(3)?,
                observed,
                away: row.get(8)?,
                chat_missing: row.get(10)?,
            };
            let adopting: Option<String> = row.get(7)?;
            if let Some(mut wait) = self.wait_for(
                &agent,
                &residence,
                row.get(5)?,
                row.get(6)?,
                adopting.as_deref(),
                &homes,
            ) {
                wait.since = wait.since.max(row.get(9)?);
                waits.insert(agent, wait);
            }
        }
        Ok(waits)
    }

    // Like `wait`, check replacement before restore so the app shows the
    // reason that is currently preventing message delivery.
    fn wait_for(
        &self,
        agent: &str,
        residence: &Residence<'_>,
        replacement_claim: bool,
        folder_at: Option<i64>,
        adopting: Option<&str>,
        homes: &BTreeMap<String, FonsoWait>,
    ) -> Option<AdmissionWait> {
        let hold = |reason, since| Some(AdmissionWait { reason, since });
        let missing = |since| {
            residence.chat_missing.then(|| AdmissionWait {
                reason: FonsoWait::ChatMissing,
                since: residence.observed.unwrap_or(since).max(since),
            })
        };
        if let Some(marker) = &self.replacement {
            let since = marker.seen_at_ms;
            if marker.replacement.state == ReplacementState::Replaced {
                return hold(FonsoWait::Replaced, since);
            }
            if let Some(wait) = residence.wait_since(since) {
                return hold(wait, since);
            }
            if replacement_claim {
                return missing(since).or_else(|| {
                    hold(
                        FonsoWait::ReplacementSummary,
                        residence.observed.unwrap_or(since),
                    )
                });
            }
        }
        let Some(marker) = self.restore.as_ref().filter(|m| m.fonsos.contains(agent)) else {
            let (replaced_at, restored_at) = self.times();
            return missing(replaced_at.max(restored_at).unwrap_or_default());
        };
        let since = marker.restored_at_ms;
        if marker.deleted_fonsos.contains(agent) {
            return hold(FonsoWait::NotHere, since);
        }
        let chat = marker.chats.agents.get(agent);
        if chat == Some(&RestoreAbortAnswer::SessionUnknown)
            && adopting.is_some_and(|cut| marker.arrivals.contains(cut))
            && !homes.contains_key(agent)
        {
            return hold(FonsoWait::ChatMissing, residence.observed.unwrap_or(since));
        }
        if let Some(wait) = residence.wait_since(since) {
            return hold(wait, since);
        }
        if let Some(wait) = missing(since) {
            return Some(wait);
        }
        let ready_at = residence.observed.unwrap_or(since);
        if let Some(folder_at) = folder_at {
            return hold(FonsoWait::Folder, ready_at.max(folder_at));
        }
        match chat {
            None => hold(FonsoWait::Chat, ready_at),
            Some(RestoreAbortAnswer::SessionUnknown) => hold(FonsoWait::ChatMissing, ready_at),
            _ => None,
        }
    }
}

struct Residence<'a> {
    status: Option<&'a str>,
    epoch: i64,
    moving: bool,
    observed: Option<i64>,
    away: bool,
    chat_missing: bool,
}

impl Residence<'_> {
    fn wait_since(&self, since: i64) -> Option<FonsoWait> {
        let claim = self
            .status
            .filter(|_| self.observed.is_some_and(|at| at > since));
        observed_wait(claim.map(|status| (status, self.epoch, self.moving)))
            .or_else(|| self.away.then_some(FonsoWait::Residence))
    }
}
