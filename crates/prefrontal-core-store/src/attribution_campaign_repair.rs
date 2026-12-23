use super::*;
use prefrontal_core::manager::substrate::WorkerPlacement;
use serde_json::Value;

const LOOKBACK_MS: i64 = 30 * 24 * 60 * 60 * 1_000;
const PAGE_SIZE: usize = 100;

#[derive(PartialEq, Eq)]
struct Cursor {
    since: i64,
    after: i64,
    through: i64,
}

fn cursor(conn: &Connection) -> rusqlite::Result<Option<Cursor>> {
    conn.query_row(
        "SELECT since_ms,after_ordinal,through_ordinal
         FROM attribution_campaign_oneshot_repair WHERE id=1",
        [],
        |r| {
            Ok(Cursor {
                since: r.get(0)?,
                after: r.get(1)?,
                through: r.get(2)?,
            })
        },
    )
    .optional()
}

fn discover(conn: &Connection, cursor: &Cursor) -> rusqlite::Result<(i64, Vec<(Fact, String)>)> {
    let mut query = conn.prepare(
        "SELECT ordinal,run_key,session_id,started_at_ms,detail_json,caller_project_id
         FROM observe_runs WHERE kind='oneshot' AND ordinal>?1 AND ordinal<=?2
         ORDER BY ordinal LIMIT ?3",
    )?;
    let mut rows = query.query(params![
        cursor.after,
        cursor.through,
        crate::sql_int::bind(PAGE_SIZE)?
    ])?;
    let mut source = conn.prepare(
        "SELECT c.caller_project_id FROM llm_attempt a JOIN consult c USING(consult_id)
         WHERE a.attempt_id=?1 AND a.consult_id=?2 AND a.session_id=?3
           AND a.phase=?4 AND a.subject_key=?5
           AND c.caller_project_id_provisional=0 AND c.caller_project_id!=''",
    )?;
    let placement = WorkerPlacement::default();
    let mut corrections = Vec::new();
    let mut after = cursor.after;
    for _ in 0..PAGE_SIZE {
        let Some(row) = rows.next()? else {
            after = cursor.through;
            break;
        };
        after = row.get(0)?;
        if row.get::<_, i64>(3)? < cursor.since {
            continue;
        }
        let detail: String = row.get(4)?;
        let Ok(detail) = serde_json::from_str::<Value>(&detail) else {
            continue;
        };
        // Consult harvest records these keys together. A matching session name or
        // checkout path alone does not establish the observation's owner.
        let (Some(attempt), Some(consult), Some(phase), Some(subject)) = (
            detail["attemptId"].as_str(),
            detail["consultId"].as_str(),
            detail["phase"].as_str(),
            detail["subject"].as_str(),
        ) else {
            continue;
        };
        let session: String = row.get(2)?;
        let project: Option<String> = source
            .query_row(params![attempt, consult, session, phase, subject], |r| {
                r.get(0)
            })
            .optional()?;
        let stamped: Option<String> = row.get(5)?;
        let Some(project) = project.filter(|p| stamped.as_ref().is_none_or(|s| s == p)) else {
            continue;
        };
        let run: String = row.get(1)?;
        let subject = session_subject(&placement.module, &placement.harness, &session);
        let wire_subject = session_subject(
            &placement.module,
            &placement.harness,
            &wrap_broca_session(&session),
        );
        let eligible = |fact: &Fact| {
            fact.workload == "oneshot"
                && fact.project_id.is_none()
                && fact.effective_from_ms >= cursor.since
        };
        if let Some(fact) = current(conn, &run_subject(&subject, &run))?.filter(eligible) {
            if matches!(fact.parent.as_ref(), Some(parent) if parent == &subject || parent == &wire_subject)
            {
                corrections.push((fact, project.clone()));
            }
        }
        // Live harvest uses the bare session; the older attribution backfill
        // wraps it for Broca. Either fact may already exist.
        for subject in [subject, wire_subject] {
            if let Some(fact) = current(conn, &subject)?.filter(eligible) {
                corrections.push((fact, project.clone()));
            }
        }
    }
    Ok((after, corrections))
}

impl AlfonsoCoreStore {
    /// Append one page of project corrections using retained consult evidence.
    /// Discovery uses a reader; only the corrections and cursor use the writer.
    pub fn repair_campaign_oneshot_projects_batch(&self, now: i64) -> Result<bool, CoreStoreError> {
        if self.with_read(cursor)?.is_none() {
            self.with_conn(|conn| {
                conn.execute(
                    "INSERT OR IGNORE INTO attribution_campaign_oneshot_repair(id,since_ms,through_ordinal)
                     SELECT 1,?1,COALESCE(MAX(ordinal),0) FROM observe_runs WHERE kind='oneshot'",
                    [now.saturating_sub(LOOKBACK_MS)],
                )
            })
            .map_err(|error| CoreStoreError::new(error.to_string()))?;
        }
        let page = self.with_read(|conn| {
            let Some(cursor) = cursor(conn)?.filter(|c| c.after < c.through) else {
                return Ok(None);
            };
            let (after, corrections) = discover(conn, &cursor)?;
            Ok(Some((cursor, after, corrections)))
        })?;
        let Some((before, after, corrections)) = page else {
            return Ok(true);
        };
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            if cursor(&tx)?.as_ref() != Some(&before) {
                return Ok(false);
            }
            for (fact, project) in corrections {
                if current(&tx, &fact.subject)?.is_some_and(|current| current.seq == fact.seq) {
                    supersede_project(&tx, fact, &project, now)?;
                }
            }
            tx.execute(
                "UPDATE attribution_campaign_oneshot_repair SET after_ordinal=?1 WHERE id=1",
                [after],
            )?;
            tx.commit()?;
            Ok(after == before.through)
        })
        .map_err(|error| CoreStoreError::new(error.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core::consult::store::ConsultStore;
    use prefrontal_core::consult::types::{
        ConsultPhase, CreateConsultInput, PrepareLlmAttemptInput,
    };

    fn attempt(
        store: &AlfonsoCoreStore,
        consult: &str,
        project: &str,
        provisional: bool,
        at: i64,
    ) -> String {
        let root = "/same-checkout";
        let identity = crate::ProjectIdentitySnapshot::new(
            root,
            project,
            provisional,
            provisional.then_some(at),
        )
        .unwrap();
        store
            .create_consult_with_project_identity(
                &CreateConsultInput {
                    consult_id: consult.into(),
                    caller_kind: "athena".into(),
                    caller_session: None,
                    caller_directory: root.into(),
                    prompt_json: r#"{"prompt":"review"}"#.into(),
                    panel_context: None,
                    resolved_scope_json: r#"{"root":"/same-checkout"}"#.into(),
                    roster_json: "[]".into(),
                    selection_mode: "roster".into(),
                    effective_config_json: None,
                    available_models_json: "[]".into(),
                    exclude_route_keys_json: "[]".into(),
                    subscription_keys_json: "[]".into(),
                    caller_provider_id: "provider".into(),
                    evidence_head_sha: String::new(),
                    evidence_ref: None,
                    evidence_includes_json: "[]".into(),
                    spec_draft_snapshot: None,
                },
                &identity,
                at,
            )
            .unwrap();
        let attempt_id = format!("{consult}-classify-a1");
        let session_id = format!("consult-{attempt_id}");
        let payload = r#"{"method":"session.send","params":{"prompt":"frozen"}}"#;
        store
            .prepare_llm_attempt(
                &PrepareLlmAttemptInput {
                    attempt_id,
                    consult_id: consult.into(),
                    phase: ConsultPhase::Classify,
                    round: -1,
                    subject_key: String::new(),
                    attempt_n: 1,
                    input_evidence_watermark: 0,
                    send_payload_json: payload.into(),
                    payload_digest: prefrontal_core::consult::payload_digest(payload).unwrap(),
                    registry_context_json: None,
                    session_id: session_id.clone(),
                    send_id: format!("send-{consult}"),
                    next_action_at: at,
                },
                at,
            )
            .unwrap();
        session_id
    }

    fn observation(
        store: &AlfonsoCoreStore,
        session: &str,
        run: &str,
        consult: &str,
        at: i64,
    ) -> Subject {
        let detail = serde_json::json!({
            "attemptId": format!("{consult}-classify-a1"),
            "consultId": consult,
            "phase": "classify",
            "subject": "",
            "structuredOutput": {},
        });
        store
            .start_observe_run("oneshot", run, session, "/same-checkout", "model", at)
            .unwrap();
        store
            .finish_observe_run("oneshot", run, "ok", at, &detail.to_string())
            .unwrap();
        let wire = session_subject("broca", "broca", &wrap_broca_session(session));
        let run = run_subject(&wire, run);
        store
            .with_conn(|conn| {
                let tx = conn.unchecked_transaction()?;
                insert(
                    &tx,
                    session_fact(wire.clone(), None, None, "oneshot", None, None, at, at),
                )?;
                insert(
                    &tx,
                    session_fact(run.clone(), None, Some(wire), "oneshot", None, None, at, at),
                )?;
                tx.commit()
            })
            .unwrap();
        run
    }

    #[test]
    fn campaign_oneshot_attribution_repair_resumes_and_requires_a_matching_confirmed_attempt() {
        let dir = crate::ScratchDir::new("campaign-oneshot-repair");
        let descriptor = crate::dev_descriptor(
            "campaign-oneshot-repair",
            dir.join("store.db").to_string_lossy(),
        );
        let store = crate::open_migrated_for_tests(&descriptor).unwrap();
        let now = 2 * LOOKBACK_MS;
        let at = now - 1_000;
        let session = attempt(&store, "ct_owned", "pj-confirmed", false, at);
        let provisional = attempt(&store, "ct_provisional", "pj-unconfirmed", true, at);
        let first = observation(&store, &session, "first-run", "ct_owned", at);
        // Leave the second run on a different page without creating unrelated facts.
        store.with_conn(|conn| conn.execute(
            "WITH RECURSIVE padding(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM padding WHERE n<?1)
             INSERT INTO observe_runs(kind,run_key,session_id,project_root,model,started_at_ms,state,detail_json)
             SELECT 'oneshot','other-'||n,'other-'||n,'/same-checkout','model',?2,'ok','{}' FROM padding",
            params![crate::sql_int::bind(PAGE_SIZE - 1)?, at],
        )).unwrap();
        let second = observation(&store, &session, "second-run", "ct_owned", at);
        let unknown = observation(&store, &provisional, "unknown-run", "ct_provisional", at);
        let unrelated = observation(&store, "consult-lookalike", "unrelated-run", "ct_owned", at);
        let bare = session_subject("broca", "broca", &session);
        let wire = session_subject("broca", "broca", &wrap_broca_session(&session));
        let before = store.attribution_read(0, 100).unwrap();

        assert!(!store.repair_campaign_oneshot_projects_batch(now).unwrap());
        assert_eq!(
            store
                .attribution_read(before.through, 100)
                .unwrap()
                .facts
                .len(),
            3
        );
        drop(store);

        let store = crate::open_migrated_for_tests(&descriptor).unwrap();
        assert!(store
            .repair_campaign_oneshot_projects_batch(now + 1)
            .unwrap());
        let after = store.attribution_read(before.through, 100).unwrap();
        assert_eq!(after.facts.len(), 4);
        for subject in [bare, wire, first, second] {
            let before = before
                .facts
                .iter()
                .find(|fact| fact.subject == subject)
                .unwrap();
            let corrected = after
                .facts
                .iter()
                .find(|fact| fact.subject == subject)
                .unwrap();
            assert_eq!(corrected.project_id.as_deref(), Some("pj-confirmed"));
            assert_eq!(corrected.supersedes.as_ref(), Some(&before.fact_id));
            assert_eq!(corrected.effective_from_ms, before.effective_from_ms);
        }
        store
            .with_read(|conn| {
                for run in [unknown, unrelated] {
                    let fact = current(conn, &run)?.unwrap();
                    assert!(fact.project_id.is_none());
                    assert!(current(conn, fact.parent.as_ref().unwrap())?
                        .unwrap()
                        .project_id
                        .is_none());
                }
                Ok(())
            })
            .unwrap();
        assert!(store
            .repair_campaign_oneshot_projects_batch(now + 2)
            .unwrap());
        assert!(store
            .attribution_read(after.through, 100)
            .unwrap()
            .facts
            .is_empty());
    }
}
