use super::*;

#[derive(Debug, Deserialize)]
pub struct CopyChanged {
    pub agent_id: String,
    pub package: String,
    pub flow_id: String,
    pub seq: u64,
    pub state: State,
    pub card_id: Option<String>,
}

#[derive(Default)]
pub struct Statuses {
    pub desired: BTreeMap<String, Status>,
    observed: BTreeMap<String, Status>,
}

impl Statuses {
    pub fn get(&self, package: &str) -> Option<&Status> {
        self.desired.get(package).or_else(|| {
            let mapped = mapped_id(package)?;
            self.observed.get(&mapped)
        })
    }

    /// Prefer the copy observation. An older ensure reply without a sequence
    /// may have left a receipt only in the desired row.
    pub fn copy_is_ensured(&self, package: &str, mapped_package: &str) -> bool {
        self.observed
            .get(mapped_package)
            .or_else(|| self.desired.get(package))
            .is_some_and(|copy| copy.state.as_deref() == Some(State::Ensured.as_str()))
    }
}

pub(super) fn statuses(c: &Connection, agent: &str) -> rusqlite::Result<Statuses> {
    let mut stmt = c.prepare_cached(
        "SELECT package, state, card_id FROM agent_catalog_flow_copy WHERE agent_id=?1",
    )?;
    let observed = stmt
        .query_map([agent], |r| {
            Ok((
                r.get(0)?,
                Status {
                    state: r.get(1)?,
                    card_id: r.get(2)?,
                    ..Status::default()
                },
            ))
        })?
        .collect::<rusqlite::Result<BTreeMap<String, Status>>>()?;
    let desired = desired(c, agent)?
        .into_iter()
        .map(|(package, row)| {
            let mut status = row.status;
            // A flow skipped because it is a template has no copy at Basal and
            // nothing failed, so show it like a flow with no copy yet rather
            // than as a failed setup.
            let skipped_template = row.desired == "absent"
                && status.error.as_deref() == Some(catalog_reconcile::SWE_HEAD_ROLLOUT_TEMPLATE);
            if row.desired == "off" && !row.answered && status.error.is_some() {
                status = Status {
                    error: status.error,
                    stopping: true,
                    ..Status::default()
                };
            } else if row.desired == "off" || skipped_template {
                status = Status {
                    template: skipped_template,
                    ..Status::default()
                };
            } else if let Some(copy) = mapped_id(&package).and_then(|id| observed.get(&id)) {
                status.state.clone_from(&copy.state);
                status.card_id.clone_from(&copy.card_id);
            }
            (package, status)
        })
        .collect();
    Ok(Statuses { desired, observed })
}

pub(super) fn record(
    c: &Connection,
    agent: &str,
    mapped: &str,
    seq: Option<u64>,
    state: Option<State>,
    card: Option<&str>,
) -> rusqlite::Result<bool> {
    let state = state.map(State::as_str);
    let rows = if let Some(seq) = seq {
        let seq = i64::try_from(seq).map_err(|_| rusqlite::Error::InvalidQuery)?;
        c.execute(
            "INSERT INTO agent_catalog_flow_copy(agent_id,package,seq,state,card_id)
             VALUES (?1,?2,?3,?4,?5) ON CONFLICT(agent_id,package) DO UPDATE
             SET seq=excluded.seq,state=excluded.state,card_id=excluded.card_id
             WHERE excluded.seq > agent_catalog_flow_copy.seq",
            params![agent, mapped, seq, state, card],
        )?
    } else {
        // An older reply updates the display without forgetting the high-water mark.
        c.execute(
            "UPDATE agent_catalog_flow_copy SET state=?3,card_id=?4 WHERE agent_id=?1 AND package=?2",
            params![agent, mapped, state, card],
        )?
    };
    Ok(rows != 0)
}

pub(super) fn has_newer(
    c: &Connection,
    agent: &str,
    mapped: &str,
    seq: u64,
) -> rusqlite::Result<bool> {
    let seq = i64::try_from(seq).map_err(|_| rusqlite::Error::InvalidQuery)?;
    c.query_row(
        "SELECT EXISTS(SELECT 1 FROM agent_catalog_flow_copy
         WHERE agent_id=?1 AND package=?2 AND seq>?3)",
        params![agent, mapped, seq],
        |r| r.get(0),
    )
}

impl AlfonsoCoreStore {
    pub fn record_catalog_flow_copy(&self, event: &CopyChanged) -> Result<bool, CoreStoreError> {
        self.with_conn_mut(|c| {
            record(
                c,
                &event.agent_id,
                &event.package,
                Some(event.seq),
                Some(event.state),
                event.card_id.as_deref(),
            )
        })
    }
}
