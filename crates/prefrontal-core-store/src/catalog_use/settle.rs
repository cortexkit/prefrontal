use super::*;

#[derive(Debug, PartialEq, Eq)]
pub enum Outcome {
    Confirmed,
    Retry,
    ReadAgain,
    NotResident(BTreeSet<String>),
    Missing(BTreeSet<String>),
    Refused,
}

impl AlfonsoCoreStore {
    pub fn settle_catalog_use(
        &self,
        key: &str,
        outcome: Outcome,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let Some((payload, detach, attempts)) = tx.query_row(
                "SELECT payload_json,detach_sequence,attempts FROM catalog_use_request WHERE request_key=?1",
                [key], |r| Ok((decode::<Payload>(&r.get::<_, String>(0)?)?, r.get::<_, Option<i64>>(1)?, r.get::<_, u32>(2)?)),
            ).optional()? else { return Ok(()) };
            if outcome == Outcome::Retry {
                let delay = (250_i64 << attempts.saturating_sub(1).min(7)).min(30_000);
                tx.execute(
                    "UPDATE catalog_use_request SET retry_at_ms=?2,attempts=attempts+1 WHERE request_key=?1",
                    params![key, now.saturating_add(delay)],
                )?;
            } else {
                tx.execute("DELETE FROM catalog_use_request WHERE request_key=?1", [key])?;
                if let Some(sequence) = detach {
                    tx.execute("DELETE FROM catalog_detach_clear WHERE sequence=?1", [sequence])?;
                }
                match &payload.operation {
                    Operation::Set { user, .. } | Operation::Clear { user, .. } => {
                        settle_user(&tx, user, &payload, &outcome)?;
                    }
                    Operation::Sync { users, .. } => {
                        for user in users.keys() {
                            settle_user(&tx, user, &payload, &outcome)?;
                        }
                    }
                }
            }
            tx.commit()
        })
    }
}

fn settle_user(
    c: &Connection,
    user: &str,
    payload: &Payload,
    outcome: &Outcome,
) -> rusqlite::Result<()> {
    let report = payload.reports.get(user);
    match outcome {
        Outcome::Confirmed => {
            if let Some(report) = report {
                c.execute(
                    "INSERT INTO catalog_use_state(agent_id,confirmed_json,confirmed_by) VALUES(?1,?2,?3)
                     ON CONFLICT(agent_id) DO UPDATE SET confirmed_json=excluded.confirmed_json,
                     confirmed_by=excluded.confirmed_by,blocked_input=NULL",
                    params![user, encode(&report.confirmed)?, report.input.projection.0],
                )?;
            } else if let Operation::Clear { package, .. } = &payload.operation {
                // A detach at an old incarnation must not erase a newer use.
                let confirmed: Option<String> = c
                    .query_row(
                        "SELECT confirmed_json FROM catalog_use_state WHERE agent_id=?1",
                        [user],
                        |r| r.get(0),
                    )
                    .optional()?
                    .flatten();
                if let Some(confirmed) = confirmed {
                    let mut uses: Uses = decode(&confirmed)?;
                    if uses.persona.as_ref() == Some(package) {
                        uses.persona = None;
                    }
                    uses.skills.remove(package);
                    c.execute(
                        "UPDATE catalog_use_state SET confirmed_json=?2 WHERE agent_id=?1",
                        params![user, encode(&uses)?],
                    )?;
                }
            }
        }
        Outcome::ReadAgain => {
            c.execute(
                "INSERT INTO catalog_use_state(agent_id,after_read) VALUES(?1,1)
                 ON CONFLICT(agent_id) DO UPDATE SET after_read=1,blocked_input=NULL",
                [user],
            )?;
            catalog_reconcile::mark_sync_due(c, user)?;
        }
        Outcome::NotResident(users) if users.contains(user) => {
            hold_for_residence(c, user)?;
            catalog_reconcile::mark_sync_due(c, user)?;
        }
        Outcome::Missing(users) if users.contains(user) => {
            c.execute("DELETE FROM catalog_detach_clear WHERE agent_id=?1", [user])?;
            c.execute("DELETE FROM catalog_use_sync_due WHERE agent_id=?1", [user])?;
            hold_for_residence(c, user)?;
        }
        Outcome::NotResident(_) | Outcome::Missing(_) => {
            // None of the rejected page was applied. A fresh page can now
            // include the other users without waiting for the refused ones.
            catalog_reconcile::mark_sync_due(c, user)?;
        }
        Outcome::Refused => {
            c.execute(
                "INSERT INTO catalog_use_state(agent_id,blocked_input) VALUES(?1,?2)
                 ON CONFLICT(agent_id) DO UPDATE SET confirmed_json=NULL,blocked_input=excluded.blocked_input",
                params![user, report.map(|report| &report.input).or(payload.detach_input.as_ref()).map(encode).transpose()?],
            )?;
        }
        Outcome::Retry => unreachable!("retries never settle a user"),
    }
    Ok(())
}

pub(super) fn hold_for_residence(c: &Connection, user: &str) -> rusqlite::Result<()> {
    c.execute(
        "INSERT INTO catalog_use_state(agent_id,after_residence) VALUES(?1,1)
         ON CONFLICT(agent_id) DO UPDATE SET after_residence=1,blocked_input=NULL,confirmed_json=NULL",
        [user],
    )?;
    Ok(())
}
