//! Leaves out automatic ensures for flows Basal serves only as templates.
//!
//! Basal refuses to ensure a flow that takes a setting with no default: a
//! Fonso starts an instance of it when it needs one. Without this check, each
//! head plan rebuild would send those ensures again for every Fonso.

use super::*;

/// What a claim knows about Basal's `flow.templates` answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FlowTemplates<'a> {
    /// Not read yet. The claim holds back only the ensures the answer could
    /// make unnecessary.
    Unread,
    /// The read failed, which says nothing about any flow, so every ensure
    /// that is due is sent.
    Unavailable,
    /// Listed or ability flows whose every `flow.templates` row takes a setting
    /// with no default. Any other such flow is ensured.
    Read(&'a [String]),
}

#[derive(Debug, PartialEq, Eq)]
pub enum Claim {
    Nothing,
    Send(Send),
    /// Only ensures that `flow.templates` could make unnecessary are left.
    /// Claim again with the answer.
    ReadTemplates,
}

/// An automatic ensure that is due and is not simply sent: it may be for a
/// template, or a rebuild reopened a flow Basal had no copy of.
pub(super) struct Check {
    pub(super) package: String,
    /// No copy is known to run, so a template answer can replace the ensure.
    replaceable: bool,
    absent: bool,
    refused: bool,
}

impl Check {
    pub(super) fn waits(&self, templates: FlowTemplates<'_>) -> bool {
        self.replaceable && templates == FlowTemplates::Unread
    }

    fn is_template(&self, templates: FlowTemplates<'_>) -> bool {
        self.replaceable
            && matches!(templates, FlowTemplates::Read(names) if names.contains(&self.package))
    }
}

/// A saved choice or a pending request is a person's decision, so those rows
/// never wait here. Neither does a replay for a copy that Basal accepted or
/// may have accepted: only a row Basal refused, had no copy of, or was never
/// asked about can turn out to need no ensure.
pub(super) fn due(
    c: &Connection,
    agent: &str,
    wanted: &Wanted,
    rows: &BTreeMap<String, Desired>,
    skip: &BTreeMap<String, i64>,
) -> rusqlite::Result<Vec<Check>> {
    let mut checks: Vec<_> = rows
        .values()
        .filter(|row| {
            !row.answered
                && row.pending.is_none()
                && !wanted.choices.contains_key(&row.package)
                && skip.get(&row.package) != Some(&row.generation)
                && wanted
                    .needs
                    .get(&row.package)
                    .is_some_and(|need| *need != Need::Optional)
        })
        .filter_map(|row| {
            let absent = row.desired == "absent";
            // A rebuild keeps the error on the row when it reopens it.
            let refused = row.desired == "on" && row.status.error.is_some();
            // Later generations may follow a copy that this row no longer
            // shows, so only the first one proves that nothing was sent.
            let never_sent = row.desired == "on" && row.generation == 1 && row.attempt == 0;
            (absent || refused || never_sent).then(|| Check {
                package: row.package.clone(),
                replaceable: true,
                absent,
                refused,
            })
        })
        .collect();
    if !checks.is_empty() {
        let mut stmt = c.prepare_cached(
            "SELECT package FROM agent_catalog_flow_copy
             WHERE agent_id=?1 AND state IN ('ensured','pending')",
        )?;
        let copies = stmt
            .query_map([agent], |r| r.get(0))?
            .collect::<rusqlite::Result<BTreeSet<String>>>()?;
        for check in &mut checks {
            check.replaceable =
                mapped_id(&check.package).is_some_and(|mapped| !copies.contains(&mapped));
        }
    }
    Ok(checks)
}

/// Settle the ensures `templates` makes unnecessary and turn the other
/// reopened flows back on. Returns the packages that still wait for the answer.
pub(super) fn settle(
    c: &Connection,
    agent: &str,
    listed: &[ListedFlow],
    skip: &BTreeMap<String, i64>,
    templates: FlowTemplates<'_>,
) -> rusqlite::Result<BTreeSet<String>> {
    let rows = desired(c, agent)?;
    let mut waiting = BTreeSet::new();
    for check in due(c, agent, &wanted(c, agent, listed)?, &rows, skip)? {
        if check.waits(templates) {
            waiting.insert(check.package);
        } else if !check.is_template(templates) {
            if check.absent {
                transition(c, agent, &check.package, "on")?;
            }
        } else if check.refused {
            // Keep the refusal and the `on` target. An earlier copy may still
            // run, and turning the flow off later must still remove it.
            c.execute(
                "UPDATE agent_catalog_flow_desired SET answered=1 WHERE agent_id=?1 AND package=?2",
                params![agent, check.package],
            )?;
        } else {
            record_skipped_template(c, agent, &check.package)?;
        }
    }
    Ok(waiting)
}

/// Record a listed flow as a template with no per-Fonso copy. The row is
/// `absent` rather than `off` so that only a later rebuild looks at it again.
pub(crate) fn record_skipped_template(
    c: &Connection,
    agent: &str,
    package: &str,
) -> rusqlite::Result<()> {
    c.execute(
        "UPDATE agent_catalog_flow_desired SET desired='absent',answered=1,attempt=0,
             last_state=NULL,last_card_id=NULL,last_error_code=?3
         WHERE agent_id=?1 AND package=?2",
        params![agent, package, catalog_reconcile::SWE_HEAD_ROLLOUT_TEMPLATE],
    )?;
    Ok(())
}
