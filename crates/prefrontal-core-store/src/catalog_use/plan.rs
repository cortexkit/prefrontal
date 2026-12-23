use super::*;

fn is_open(c: &Connection, agent: &str) -> rusqlite::Result<bool> {
    c.query_row(
        "SELECT EXISTS(SELECT 1 FROM catalog_use_open WHERE agent_id=?1)",
        [agent],
        |r| r.get(0),
    )
}

pub(super) fn drop_unsent(c: &Connection, agent: &str) -> rusqlite::Result<()> {
    c.execute(
        "DELETE FROM catalog_use_request WHERE attempts=0 AND detach_sequence IS NULL
         AND request_key=(SELECT request_key FROM catalog_use_open WHERE agent_id=?1)",
        [agent],
    )?;
    Ok(())
}

pub(super) fn settle_terminal_detaches(c: &Connection) -> rusqlite::Result<bool> {
    // The residence watcher stops updating the mirror when terminal_reason
    // is set. Drop the detach even if the mirror still says held_here.
    let requests = c.execute(
        "DELETE FROM catalog_use_request WHERE detach_sequence IS NOT NULL AND request_key IN (
           SELECT o.request_key FROM catalog_use_open o JOIN agent a USING(agent_id)
           WHERE a.terminal_reason IS NOT NULL
         )",
        [],
    )?;
    let clears = c.execute(
        "DELETE FROM catalog_detach_clear WHERE agent_id IN (
           SELECT d.agent_id FROM catalog_detach_clear d JOIN agent a USING(agent_id)
           WHERE a.terminal_reason IS NOT NULL
         )",
        [],
    )?;
    Ok(requests != 0 || clears != 0)
}

pub(super) fn promote_detaches(c: &Connection, projection: &(String, u64)) -> rusqlite::Result<()> {
    let rows = c.prepare_cached(
        "SELECT d.sequence,d.agent_id,d.package,d.incarnation,d.request_key
         FROM catalog_detach_clear d JOIN entorhinal_residence e USING(agent_id)
         WHERE NOT EXISTS(SELECT 1 FROM catalog_use_state s WHERE s.agent_id=d.agent_id AND s.after_residence)
         ORDER BY d.sequence",
    )?.query_map([], |r| Ok((r.get(0)?, r.get::<_, String>(1)?, PackageUse { package: r.get(2)?, incarnation: r.get(3)? }, r.get(4)?)))?
        .collect::<Result<Vec<_>, _>>()?;
    for (sequence, user, package, key) in rows {
        if !is_open(c, &user)? && detach_dispatchable(c, &user)? {
            let application = catalog_plan::inputs(c, &user)?;
            enqueue(
                c,
                &Payload {
                    operation: Operation::Clear { user, package },
                    reports: BTreeMap::new(),
                    detach_input: Some(ReportInput {
                        projection: projection.clone(),
                        application,
                    }),
                },
                Some((sequence, key)),
            )?;
        }
    }
    Ok(())
}

struct State {
    confirmed: Option<Uses>,
    confirmed_by: Option<String>,
    blocked_input: Option<String>,
    waiting: bool,
    force_sync: bool,
}

fn state(c: &Connection, agent: &str) -> rusqlite::Result<State> {
    c.query_row(
        "SELECT s.confirmed_json,s.confirmed_by,s.blocked_input,
                coalesce(s.after_read OR s.after_residence,0),d.agent_id IS NOT NULL
         FROM (SELECT ?1 AS agent_id) a LEFT JOIN catalog_use_state s USING(agent_id)
           LEFT JOIN catalog_use_sync_due d USING(agent_id)",
        [agent],
        |r| {
            Ok(State {
                confirmed: r
                    .get::<_, Option<String>>(0)?
                    .map(|s| decode(&s))
                    .transpose()?,
                confirmed_by: r.get(1)?,
                blocked_input: r.get(2)?,
                waiting: r.get(3)?,
                force_sync: r.get(4)?,
            })
        },
    )
}

pub(super) fn plan_one(
    c: &Connection,
    projection: &(String, u64),
    candidate: Candidate,
    locked: &BTreeMap<String, String>,
) -> rusqlite::Result<Option<(String, Report)>> {
    let user = &candidate.agent_id;
    if is_open(c, user)? || !candidate_current(c, user, &candidate.inputs)? {
        return Ok(None);
    }
    let state = state(c, user)?;
    if state.waiting
        || candidate
            .uses
            .packages()
            .any(|p| locked.get(&p.package) != Some(&p.incarnation))
    {
        return Ok(None);
    }
    let input = ReportInput {
        projection: projection.clone(),
        application: candidate.inputs,
    };
    if state.blocked_input.as_deref() == Some(&encode(&input)?) {
        return Ok(None);
    }
    let mut report = Report {
        input,
        confirmed: candidate.uses,
    };
    if !state.force_sync && state.confirmed_by.as_ref() == Some(&projection.0) {
        if let Some(confirmed) = state.confirmed {
            if confirmed == report.confirmed {
                return Ok(None);
            }
            if let Some((operation, after_delta)) = delta(user, &confirmed, &report.confirmed) {
                report.confirmed = after_delta;
                enqueue(
                    c,
                    &Payload {
                        operation,
                        reports: BTreeMap::from([(user.clone(), report)]),
                        detach_input: None,
                    },
                    None,
                )?;
                return Ok(None);
            }
        }
    }
    Ok(Some((candidate.agent_id, report)))
}

fn resident(c: &Connection, user: &str) -> rusqlite::Result<bool> {
    c.query_row(
        "SELECT EXISTS(SELECT 1 FROM entorhinal_residence e JOIN agent a USING(agent_id)
         WHERE e.agent_id=?1 AND e.status='held_here' AND coalesce(e.moving,0)=0 AND a.terminal_reason IS NULL)",
        [user], |r| r.get::<_, bool>(0),
    )
}

fn candidate_current(
    c: &Connection,
    user: &str,
    inputs: &catalog_plan::Inputs,
) -> rusqlite::Result<bool> {
    Ok(resident(c, user)? && eligible(c, user)? && &catalog_plan::inputs(c, user)? == inputs)
}

fn detach_dispatchable(c: &Connection, user: &str) -> rusqlite::Result<bool> {
    if freezing(c, user)? {
        return c.query_row(
            "SELECT EXISTS(SELECT 1 FROM agent WHERE agent_id=?1 AND terminal_reason IS NULL)",
            [user],
            |r| r.get(0),
        );
    }
    Ok(resident(c, user)? && eligible(c, user)?)
}

pub(super) fn dispatchable(
    c: &Connection,
    payload: &Payload,
    detach: bool,
    process: &str,
    projection: u64,
) -> rusqlite::Result<bool> {
    if detach {
        let Operation::Clear { user, .. } = &payload.operation else {
            return Err(rusqlite::Error::InvalidQuery);
        };
        return detach_dispatchable(c, user);
    }
    for (user, report) in &payload.reports {
        let (incarnation, revision) = &report.input.projection;
        if *revision != projection
            || projection & 1 != 0
            || incarnation != process
            || !candidate_current(c, user, &report.input.application)?
        {
            return Ok(false);
        }
    }
    Ok(true)
}

fn delta(user: &str, old: &Uses, new: &Uses) -> Option<(Operation, Uses)> {
    // Entorhinal permits only one persona use. Change both rows atomically.
    if old.persona != new.persona {
        let operation = match (&old.persona, &new.persona) {
            (None, Some(package)) => Operation::Set {
                user: user.into(),
                package: package.clone(),
            },
            (Some(package), None) => Operation::Clear {
                user: user.into(),
                package: package.clone(),
            },
            _ => return None,
        };
        // Confirm only what this delta actually sent. Pin changes caused by
        // the persona switch are recomputed after the persona delta ends.
        return Some((
            operation,
            Uses {
                persona: new.persona.clone(),
                skills: old.skills.clone(),
            },
        ));
    }
    let before: BTreeSet<_> = old.packages().collect();
    let after: BTreeSet<_> = new.packages().collect();
    let mut changes = before.symmetric_difference(&after);
    let package = (*changes.next()?).clone();
    if changes.next().is_some() {
        return None;
    }
    let user = user.to_owned();
    let operation = if after.contains(&package) {
        Operation::Set { user, package }
    } else {
        Operation::Clear { user, package }
    };
    Some((operation, new.clone()))
}

pub(super) fn enqueue_pages(
    c: &Connection,
    reports: Vec<(String, Report)>,
    seen: &[PackageUse],
) -> rusqlite::Result<()> {
    let mut page = BTreeMap::new();
    let mut count = 0;
    for (user, report) in reports {
        let uses = report.confirmed.packages().count();
        if uses > PAGE_USES {
            return Err(rusqlite::Error::InvalidQuery);
        }
        if count + uses > PAGE_USES {
            enqueue_page(c, std::mem::take(&mut page), seen)?;
            count = 0;
        }
        page.insert(user, report);
        count += uses;
    }
    if !page.is_empty() {
        enqueue_page(c, page, seen)?;
    }
    Ok(())
}

fn enqueue_page(
    c: &Connection,
    reports: BTreeMap<String, Report>,
    seen: &[PackageUse],
) -> rusqlite::Result<()> {
    enqueue(
        c,
        &Payload {
            operation: Operation::Sync {
                users: reports
                    .iter()
                    .map(|(user, report)| (user.clone(), report.confirmed.clone()))
                    .collect(),
                seen: seen.to_vec(),
            },
            reports,
            detach_input: None,
        },
        None,
    )
}
