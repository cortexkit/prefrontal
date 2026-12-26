//! Hires and retirements that the moving Fonso proposed. This computer keeps the
//! action and carries it out, and only the question would leave with the Fonso. Then
//! neither computer could show the card or finish what the person approved.

use rusqlite::{Connection, OptionalExtension};

use crate::{AlfonsoCoreStore, CoreStoreError};

// A replacement is due when an approved hire ended because its install review
// changed. The same hire is then proposed again for a new approval.
const UNFINISHED: &str = "SELECT (SELECT name FROM agent_identity_replica_agent WHERE agent_id=d.proposer),
        json_extract(d.action_json,'$.action')='retire',
        coalesce(json_extract(d.action_json,'$.params.name'),json_extract(d.action_json,'$.name'),
            (SELECT name FROM agent_identity_replica_agent WHERE agent_id=json_extract(d.action_json,'$.agent_id'))),
        d.decision IS NULL
     FROM hire_decisions d JOIN ask_requests a ON a.request_id=d.ask_id
     WHERE d.proposer=?1 AND a.canceled_at IS NULL AND CASE
         WHEN d.decision IS NULL THEN d.outcome IS NULL AND a.answered_at IS NULL
             AND a.auto_proceeded_at IS NULL AND a.resolution IS NULL
         WHEN d.decision='Decline' THEN 0
         ELSE d.outcome IS NULL OR EXISTS(SELECT 1 FROM catalog_hire_replacement r
             WHERE r.original_ask_id=d.ask_id AND r.replacement_ask_id IS NULL) END
     ORDER BY d.decision IS NOT NULL, a.asked_at, d.ask_id LIMIT 1";

/// Why the Fonso can't leave yet, in the words the person reads.
pub(super) fn unfinished(c: &Connection, agent: &str) -> rusqlite::Result<Option<String>> {
    c.prepare_cached(UNFINISHED)?
        .query_row([agent], |row| {
            let name = row
                .get::<_, Option<String>>(0)?
                .unwrap_or_else(|| agent.to_owned());
            let retire: bool = row.get(1)?;
            let other = row
                .get::<_, Option<String>>(2)?
                .unwrap_or_else(|| "another Fonso".into());
            let open: bool = row.get(3)?;
            Ok(match (open, retire) {
                (true, false) => format!("{name} has proposed to hire {other}, and that's still waiting for your decision. Decide it first, then try again."),
                (true, true) => format!("{name} has proposed to retire {other}, and that's still waiting for your decision. Decide it first, then try again."),
                (false, false) => format!("The hire that {name} proposed is still being set up. Try again when it's done."),
                (false, true) => format!("The retirement that {name} proposed is still under way. Try again when it's done."),
            })
        })
        .optional()
}

/// Whether the person declined a proposal and the Fonso hasn't been told yet. That
/// takes a moment, and only this computer can do it.
pub(super) fn decline_untold(c: &Connection, agent: &str) -> rusqlite::Result<bool> {
    c.query_row(
        "SELECT EXISTS(SELECT 1 FROM hire_decisions d JOIN ask_requests a ON a.request_id=d.ask_id
         WHERE d.proposer=?1 AND d.decision='Decline' AND d.outcome IS NULL AND a.canceled_at IS NULL)",
        [agent],
        |row| row.get(0),
    )
}

impl AlfonsoCoreStore {
    /// Why a hire or a retirement that the agent proposed keeps it on this computer.
    pub fn agent_move_unfinished_proposal(
        &self,
        agent: &str,
    ) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|c| unfinished(c, agent))
    }
}
